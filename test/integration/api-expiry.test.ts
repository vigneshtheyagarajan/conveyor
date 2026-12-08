// Job deadlines over HTTP, on every backend (SQLite, PostgreSQL on PGlite, and a real server when
// CONVEYOR_TEST_DATABASE_URL is set): POST /v1/jobs, /v1/jobs/bulk and /v1/flows take
// expireAfterMs or expiresAt per job, checked as the library checks them, and nothing is stored
// when one is refused; a job shows its deadline only if it has one; GET /v1/jobs filters
// state=expired; POST /v1/jobs/:id/retry takes a new deadline.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { errorBody, startApi, type ApiResponse } from "./api-harness.js";
import type { Store } from "../../src/storage/store.js";
import { createToken } from "../../src/api/auth.js";
import { tenantId } from "../../src/core/tenant.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const iso = (ms: number) => new Date(ms).toISOString();

/** The fields of a job in every API response, as before deadlines: a job without one has exactly these. */
const JOB_FIELDS = [
  "attempts", "concurrencyKey", "createdAt", "finishedAt", "flowId", "flowKey", "id", "lastError", "leaseExpiresAt", "maxAttempts", "name", "payload", "priority",
  "progress", "queue", "result", "runAt", "scheduleId", "startedAt", "state", "tags", "terminatedBy", "timeoutMs", "traceparent", "uniqueKey", "workerId",
]; // prettier-ignore

/** Refusals every endpoint makes the same way, for a job given `deadline`. */
const REFUSED: [string, Record<string, unknown>, string][] = [
  ["both options", { expireAfterMs: 1_000, expiresAt: iso(T + 60_000) }, "give expireAfterMs or expiresAt, not both"],
  ["a deadline in the past", { expiresAt: iso(T - 1) }, "expiresAt must be later than now and than the job's run time"],
  ["a deadline at the run time", { delayMs: 5_000, expiresAt: iso(T + 5_000) }, "expiresAt must be later than now and than the job's run time"],
  ["expireAfterMs as a string", { expireAfterMs: "1000" }, "expireAfterMs must be an integer"],
  ["a fractional expireAfterMs", { expireAfterMs: 1.5 }, "expireAfterMs must be an integer"],
  ["a negative expireAfterMs", { expireAfterMs: -1 }, "expireAfterMs must be >= 0"],
  ["expiresAt as a number", { expiresAt: T + 60_000 }, "expiresAt must be a string"],
  ["expiresAt that isn't a time", { expiresAt: "tomorrow" }, "expiresAt must be an ISO-8601 timestamp"],
];

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec()];
if (TEST_DATABASE_URL) specs.push(postgresSpec(TEST_DATABASE_URL));

for (const spec of specs) {
  describe(`API deadlines: ${spec.name}`, () => {
    let h: StoreHarness;
    let api: Awaited<ReturnType<typeof startApi<Store>>>;

    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      api = await startApi({ store: h.store });
    });
    afterEach(async () => {
      await api.close();
      await h.cleanup();
    });

    const jobs = async () => (await api.conveyor.listJobs({ limit: 500 })).items;
    const expectRefused = (res: ApiResponse, message: string) => {
      expect(res.status).toBe(400);
      expect(res.body).toEqual(errorBody("validation_error", message));
    };

    describe("POST /v1/jobs", () => {
      it("takes expireAfterMs or expiresAt, and shows them only for a job that has a deadline", async () => {
        const relative = await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x", expireAfterMs: 30_000 } });
        expect(relative.status).toBe(201);
        expect(relative.body).toMatchObject({ state: "waiting", expireAfterMs: 30_000, expiresAt: iso(T + 30_000) });
        const absolute = await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x", delayMs: 1_000, expiresAt: iso(T + 60_000) } });
        expect(absolute.body).toMatchObject({ state: "delayed", expiresAt: iso(T + 60_000) });
        expect(absolute.body).not.toHaveProperty("expireAfterMs");
        const none = await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x" } });
        expect(Object.keys(none.body).sort()).toEqual(JOB_FIELDS);
        // expireAfterMs 0: no deadline, even with the queue's default.
        await api.req("PUT", "/v1/queues/q", { body: { defaultExpireAfterMs: 5_000 } });
        const off = await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x", expireAfterMs: 0 } });
        expect(Object.keys(off.body).sort()).toEqual(JOB_FIELDS);
        const byDefault = await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x" } });
        expect(byDefault.body).toMatchObject({ expireAfterMs: 5_000, expiresAt: iso(T + 5_000) });
        // GET shows the same.
        expect((await api.req("GET", `/v1/jobs/${relative.body.id}`)).body).toMatchObject({ expireAfterMs: 30_000, expiresAt: iso(T + 30_000) });
        expect(Object.keys((await api.req("GET", `/v1/jobs/${none.body.id}`)).body).sort()).toEqual(JOB_FIELDS);
      });

      it.each(REFUSED)("refuses %s with 400, storing nothing", async (_what, deadline, message) => {
        expectRefused(await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x", ...deadline } }), message);
        expect(await jobs()).toEqual([]);
      });
    });

    describe("POST /v1/jobs/bulk", () => {
      it("takes a deadline per job", async () => {
        const res = await api.req("POST", "/v1/jobs/bulk", {
          body: { jobs: [{ queue: "q", name: "a", expireAfterMs: 1_000 }, { queue: "q", name: "b", expiresAt: iso(T + 9_000) }, { queue: "q", name: "c" }] },
        });
        expect(res.status).toBe(201);
        expect(res.body.jobs.map((j: Record<string, unknown>) => [j.name, j.expireAfterMs, j.expiresAt])).toEqual([
          ["a", 1_000, iso(T + 1_000)],
          ["b", undefined, iso(T + 9_000)],
          ["c", undefined, undefined],
        ]);
      });

      it.each(REFUSED)("refuses %s in one job with 400, storing none of the batch", async (_what, deadline, message) => {
        const res = await api.req("POST", "/v1/jobs/bulk", { body: { jobs: [{ queue: "q", name: "ok", expireAfterMs: 1_000 }, { queue: "q", name: "bad", ...deadline }] } });
        expectRefused(res, message);
        expect(await jobs()).toEqual([]);
      });
    });

    describe("POST /v1/flows", () => {
      it("takes a deadline per job; a flow job that expires fails the flow as cancelled, naming it", async () => {
        const res = await api.req("POST", "/v1/flows", {
          body: { jobs: [{ key: "first", queue: "f", name: "x", expireAfterMs: 1_000 }, { key: "second", queue: "f", name: "y", dependsOn: ["first"], expireAfterMs: 1_000 }, { key: "plain", queue: "f", name: "z" }] },
        });
        expect(res.status).toBe(201);
        const [first, second, plain] = res.body.jobs as Record<string, unknown>[];
        expect(first).toMatchObject({ state: "waiting", expireAfterMs: 1_000, expiresAt: iso(T + 1_000) });
        // Blocked: its deadline is counted once its dependency settles.
        expect(second).toMatchObject({ state: "blocked", expireAfterMs: 1_000 });
        expect(second).not.toHaveProperty("expiresAt");
        expect(plain).not.toHaveProperty("expiresAt");
        expect(plain).not.toHaveProperty("expireAfterMs");
        api.clock.advance(1_000);
        await api.system.expireOverdue(api.clock.now(), 10);
        const flow = (await api.req("GET", `/v1/flows/${res.body.id}`)).body;
        expect(flow).toMatchObject({ status: "running", outcome: { event: "flow.failed", reason: "cancelled", jobId: first!.id }, counts: { expired: 1, cancelled: 1, waiting: 1 } });
      });

      it.each(REFUSED)("refuses %s in one job with 400, storing none of the flow", async (_what, deadline, message) => {
        const res = await api.req("POST", "/v1/flows", { body: { jobs: [{ key: "a", queue: "f", name: "x" }, { key: "b", queue: "f", name: "y", ...deadline }] } });
        expect(res.status).toBe(400);
        // Checked on the request (types): named by its place; checked by Conveyor: named by its key.
        const parseError = /must be (an integer|>= 0|a string|an ISO-8601 timestamp)$/.test(message);
        expect(res.body).toEqual(errorBody("validation_error", parseError ? `jobs[1]: ${message}` : `job b: ${message}`));
        expect(await jobs()).toEqual([]);
      });
    });

    describe("GET /v1/jobs?state=expired", () => {
      it("lists expired jobs only; an unknown state is a 400", async () => {
        const late = await api.conveyor.enqueue({ queue: "q", name: "x", expireAfterMs: 10 });
        await api.conveyor.enqueue({ queue: "q", name: "y" });
        api.clock.advance(10);
        await api.system.expireOverdue(api.clock.now(), 10);
        const res = await api.req("GET", "/v1/jobs?state=expired");
        expect(res.status).toBe(200);
        expect(res.body.items.map((j: { id: string; state: string }) => [j.id, j.state])).toEqual([[late.id, "expired"]]);
        expect((await api.req("GET", "/v1/queues/q")).body.counts).toMatchObject({ expired: 1, waiting: 1 });
        expectRefused(await api.req("GET", "/v1/jobs?state=gone"), "unknown state gone");
      });
    });

    describe("POST /v1/jobs/:id/retry", () => {
      it("takes a new deadline; refused ones change nothing", async () => {
        const job = await api.conveyor.enqueue({ queue: "q", name: "x", expiresAt: T + 1_000 });
        api.clock.advance(1_000);
        await api.system.expireOverdue(api.clock.now(), 10);
        const before = await api.conveyor.getJob(job.id);
        const refusals: [Record<string, unknown> | undefined, number, string][] = [
          [undefined, 409, `job ${job.id} can't be retried: its deadline (${iso(T + 1_000)}) has passed; give a new expireAfterMs or expiresAt with the retry`],
          [{ expiresAt: iso(T) }, 400, "expiresAt must be later than now"],
          [{ expireAfterMs: 5, expiresAt: iso(T + 9_000) }, 400, "give expireAfterMs or expiresAt, not both"],
          [{ expireAfterMs: "5" }, 400, "expireAfterMs must be an integer"],
          [{ expiresAt: 5 }, 400, "expiresAt must be a string"],
        ];
        for (const [body, status, message] of refusals) {
          const res = await api.req("POST", `/v1/jobs/${job.id}/retry`, body === undefined ? {} : { body });
          expect(res.status).toBe(status);
          expect(res.body).toEqual(errorBody(status === 409 ? "conflict" : "validation_error", message));
          expect(await api.conveyor.getJob(job.id)).toEqual(before);
        }
        const res = await api.req("POST", `/v1/jobs/${job.id}/retry`, { body: { expireAfterMs: 2_000 } });
        expect(res.status).toBe(200);
        expect(res.body).toMatchObject({ state: "waiting", attempts: 0, expireAfterMs: 2_000, expiresAt: iso(T + 3_000) });
      });
    });

    describe("tenants and audit", () => {
      const ACME = tenantId("acme");
      const BRAVO = tenantId("bravo");
      let tokens: Record<string, { id: string; secret: string }>;

      /** Two tenants with an admin token each, and an expired job (same queue, same deadline) in each. */
      async function twoTenants() {
        // Tokens decide the tenant: serve this store with authentication required.
        await api.close();
        api = await startApi({ store: h.store, auth: "required" });
        tokens = {};
        for (const id of [ACME, BRAVO]) {
          await api.system.insertTenant({ id, name: id, status: "active", createdAt: T, updatedAt: T });
          const { token, secret } = await createToken(api.system.forTenant(id), "admin", ["admin"], T);
          tokens[id] = { id: token.id, secret };
        }
        const jobs: Record<string, string> = {};
        for (const id of [ACME, BRAVO]) {
          const res = await api.req("POST", "/v1/jobs", { token: tokens[id]!.secret, body: { queue: "q", name: "x", expiresAt: iso(T + 1_000) } });
          jobs[id] = res.body.id;
        }
        api.clock.advance(1_000);
        await api.system.expireOverdue(api.clock.now(), 10);
        return jobs;
      }

      it("another tenant's expired job is a 404, exactly as a missing one; nothing of it changes", async () => {
        const jobs = await twoTenants();
        const as = { token: tokens[BRAVO]!.secret };
        const before = await api.system.forTenant(ACME).getJob(jobs[ACME]!);
        for (const [method, path, body] of [
          ["GET", "/v1/jobs/:id", undefined],
          ["POST", "/v1/jobs/:id/retry", undefined],
          ["POST", "/v1/jobs/:id/retry", { expiresAt: iso(T + 60_000) }],
        ] as const) {
          const foreign = await api.req(method, path.replace(":id", jobs[ACME]!), { ...as, body });
          const missing = await api.req(method, path.replace(":id", "no-such-job"), { ...as, body });
          expect(foreign.status).toBe(404);
          expect(foreign.body).toEqual(JSON.parse(JSON.stringify(missing.body).replace("no-such-job", jobs[ACME]!)));
        }
        expect((await api.req("GET", "/v1/jobs?state=expired", as)).body.items.map((j: { id: string }) => j.id)).toEqual([jobs[BRAVO]]);
        expect(await api.system.forTenant(ACME).getJob(jobs[ACME]!)).toEqual(before);
      });

      it("a retry with a new deadline and a queue's default deadline are audited with the token, the request id and the old and new values", async () => {
        const jobs = await twoTenants();
        const as = { token: tokens[ACME]!.secret, headers: { "x-request-id": "req-77" } };
        expect((await api.req("PUT", "/v1/queues/q", { ...as, body: { defaultExpireAfterMs: 5_000 } })).status).toBe(200);
        expect((await api.req("POST", `/v1/jobs/${jobs[ACME]}/retry`, { ...as, body: { expireAfterMs: 2_000 } })).status).toBe(200);
        const audit = (await api.req("GET", "/v1/audit?limit=10", as)).body.items as Record<string, unknown>[];
        const actor = { kind: "tenant", tokenId: tokens[ACME]!.id };
        expect(audit.filter((e) => e.action !== "token.create").map(({ id: _id, ...e }) => e)).toEqual([
          { tenantId: ACME, actor, action: "job.deadline", targetId: jobs[ACME], at: iso(T + 1_000), requestId: "req-77", details: { from: { expireAfterMs: null, expiresAt: T + 1_000 }, to: { expireAfterMs: 2_000, expiresAt: T + 3_000 } } },
          { tenantId: ACME, actor, action: "queue.update", targetId: "q", at: iso(T + 1_000), requestId: "req-77", changes: { defaultExpireAfterMs: { from: 0, to: 5_000 } } },
        ]);
        // The other tenant's log has none of it.
        expect((await api.req("GET", "/v1/audit?limit=10", { token: tokens[BRAVO]!.secret })).body.items.filter((e: { action: string }) => e.action !== "token.create")).toEqual([]);
      });

      it("a suspended tenant's deadline changes get 403 tenant_unavailable, changing nothing", async () => {
        const jobs = await twoTenants();
        await api.system.setTenantStatus(ACME, "suspended", T);
        const before = { job: await api.system.forTenant(BRAVO).getJob(jobs[BRAVO]!), jobs: (await api.system.forTenant(BRAVO).listJobs({ limit: 50 })).items.length };
        const as = { token: tokens[ACME]!.secret };
        for (const [method, path, body] of [
          ["POST", "/v1/jobs", { queue: "q", name: "x", expireAfterMs: 1_000 }],
          ["POST", `/v1/jobs/${jobs[ACME]}/retry`, { expiresAt: iso(T + 60_000) }],
          ["PUT", "/v1/queues/q", { defaultExpireAfterMs: 5_000 }],
        ] as const) {
          const res = await api.req(method, path, { ...as, body });
          expect(res.status).toBe(403);
          expect(res.body).toEqual(errorBody("tenant_unavailable", `tenant ${ACME} is suspended`));
        }
        await api.system.setTenantStatus(ACME, "active", T);
        const acme = api.system.forTenant(ACME);
        expect(await acme.getJob(jobs[ACME]!)).toMatchObject({ state: "expired", expiresAt: T + 1_000 });
        expect((await acme.listJobs({ limit: 50 })).items).toHaveLength(1);
        expect(await acme.getQueue("q")).toBeUndefined();
        expect((await acme.listAudit({ limit: 50 })).items.filter((e) => e.action !== "token.create")).toEqual([]);
        expect({ job: await api.system.forTenant(BRAVO).getJob(jobs[BRAVO]!), jobs: (await api.system.forTenant(BRAVO).listJobs({ limit: 50 })).items.length }).toEqual(before);
      });
    });
  });
}
