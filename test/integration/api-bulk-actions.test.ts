// Bulk actions over HTTP (docs/tags.md, "Bulk actions"): POST /v1/bulk/preview and
// /v1/bulk/{cancel,retry,delete}. The behaviour of the actions themselves is in the store contract
// (every backend); this is about the routes: validation, scopes, the signed cursor, audit entries.
import { afterEach, describe, expect, it } from "vitest";
import { INVALID_CURSOR } from "../../src/api/cursor.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { MAX_BULK_BATCH, PREVIEW_COUNT_CAP } from "../../src/core/types.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

let api: Api | undefined;
afterEach(async () => {
  await api?.close();
  api = undefined;
});

const jobs = async (a: Api, n: number, over: Record<string, unknown> = {}) => (await a.conveyor.enqueueBulk(Array.from({ length: n }, () => ({ queue: "q", name: "x", tags: ["t"], ...over })))).map((j) => j.id);

describe("POST /v1/bulk/preview", () => {
  it("counts and samples what a filter matches (and an action applies to), as job views; it changes nothing", async () => {
    api = await startApi();
    const ids = await jobs(api, 3);
    await api.conveyor.cancel(ids[0]!);
    const res = await api.req("POST", "/v1/bulk/preview", { body: { tags: ["t"], sample: 2 } });
    expect(res.status).toBe(200);
    expect(res.body).toMatchObject({ count: 3, more: false, cap: PREVIEW_COUNT_CAP });
    expect(res.body.sample.map((j: { id: string }) => j.id)).toEqual([ids[2], ids[1]]);
    expect(Object.keys(res.body.sample[0]).sort()).toContain("tags");
    expect((await api.req("POST", "/v1/bulk/preview", { body: { tags: ["t"], action: "retry" } })).body).toMatchObject({ count: 1 });
    expect((await api.req("POST", "/v1/bulk/preview", { body: { tags: ["t"], state: "cancelled", action: "cancel" } })).body).toMatchObject({ count: 0, sample: [] });
    expect((await api.conveyor.listJobs({})).items.map((j) => j.state)).toEqual(["waiting", "waiting", "cancelled"]);
  });

  it(`says "more than" ${PREVIEW_COUNT_CAP} instead of counting every match`, async () => {
    api = await startApi();
    for (let i = 0; i <= PREVIEW_COUNT_CAP; i += 1000) await jobs(api, Math.min(1000, PREVIEW_COUNT_CAP + 1 - i));
    const res = await api.req("POST", "/v1/bulk/preview", { body: { queue: "q", sample: 0 } });
    expect(res.body).toEqual({ count: PREVIEW_COUNT_CAP, more: true, cap: PREVIEW_COUNT_CAP, sample: [] });
  });

  it.each<[string, Record<string, unknown>, string]>([
    ["an unknown action", { action: "archive" }, "action must be one of cancel, retry, delete"],
    ["a sample over 100", { sample: 101 }, "sample must be <= 100"],
    ["an unknown state", { state: "sleeping" }, "unknown state sleeping"],
    ["a bad tag", { tags: ["a b"] }, 'invalid tag "a b": use A-Z a-z 0-9 _ . : -, starting with a letter or digit'],
    ["tags as a string", { tags: "a,b" }, "tags must be an array of strings"],
    ["a time that isn't ISO-8601", { createdFrom: "yesterday" }, "createdFrom must be an ISO-8601 timestamp"],
    ["an unknown tagMatch", { tags: ["a"], tagMatch: "some" }, 'tagMatch must be "all" or "any"'],
  ])("refuses %s (400)", async (_label, body, message) => {
    api = await startApi();
    const res = await api.req("POST", "/v1/bulk/preview", { body });
    expect(res.status).toBe(400);
    expect(res.body).toEqual(errorBody("validation_error", message));
  });
});

describe("POST /v1/bulk/{cancel,retry,delete}", () => {
  it("cancels, retries and deletes one batch of the jobs a filter matches, and says what it did", async () => {
    api = await startApi();
    const ids = await jobs(api, 3);
    const cancel = await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"], createdFrom: "2026-01-01T00:00:00Z" } });
    expect(cancel.status).toBe(200);
    expect(cancel.body).toEqual({
      id: expect.stringMatching(/^[0-9a-f-]{36}$/),
      action: "cancel",
      changed: 3,
      dependents: 0,
      skipped: { changed: 0, unique_key: 0, dependency: 0, deadline: 0, dependents: 0, rate_window: 0 },
      stoppedBy: null,
      more: false,
      nextCursor: null,
    });
    expect((await api.req("POST", "/v1/bulk/retry", { body: { tags: ["t"] } })).body).toMatchObject({ changed: 3 });
    await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"] } });
    expect((await api.req("POST", "/v1/bulk/delete", { body: { tags: ["t"] } })).body).toMatchObject({ changed: 3 });
    expect(await Promise.all(ids.map(async (id) => (await api!.req("GET", `/v1/jobs/${id}`)).status))).toEqual([404, 404, 404]);
  });

  it("refuses no filter at all unless all: true, a limit out of range, and bad filters (400), changing nothing", async () => {
    api = await startApi();
    await jobs(api, 2);
    for (const action of ["cancel", "retry", "delete"]) {
      const res = await api.req("POST", `/v1/bulk/${action}`, { body: {} });
      expect(res.status).toBe(400);
      expect(res.body).toEqual(errorBody("validation_error", "a bulk action needs a filter (queue, state, name, scheduleId, tags or a time range); to act on every job, pass all: true"));
    }
    expect((await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"], limit: MAX_BULK_BATCH + 1 } })).body).toEqual(errorBody("validation_error", `limit must be <= ${MAX_BULK_BATCH}`));
    expect((await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"], limit: 0 } })).body).toEqual(errorBody("validation_error", "limit must be >= 1"));
    expect((await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"], all: "yes" } })).body).toEqual(errorBody("validation_error", "all must be a boolean"));
    expect((await api.req("POST", "/v1/bulk/cancel", { body: { state: "nope" } })).status).toBe(400);
    expect((await api.conveyor.listJobs({})).items.map((j) => j.state)).toEqual(["waiting", "waiting"]);
    expect((await api.req("POST", "/v1/bulk/cancel", { body: { all: true } })).body).toMatchObject({ changed: 2 });
  });

  it(`goes batch by batch (at most ${MAX_BULK_BATCH}) with a signed cursor, bound to the action and the filter`, async () => {
    api = await startApi();
    await jobs(api, MAX_BULK_BATCH + 3);
    const first = await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"], limit: MAX_BULK_BATCH } });
    expect(first.body).toMatchObject({ changed: MAX_BULK_BATCH, more: true, nextCursor: expect.stringMatching(/^c1\./) });
    // Another filter, or another action: refused.
    for (const [path, body] of [
      ["/v1/bulk/cancel", { tags: ["t", "u"] }],
      ["/v1/bulk/cancel", { tags: ["t"], all: true }],
      ["/v1/bulk/delete", { tags: ["t"] }],
    ] as const) {
      expect(await api.req("POST", path, { body: { ...body, cursor: first.body.nextCursor } })).toMatchObject({ status: 400, body: errorBody("validation_error", INVALID_CURSOR) });
    }
    const second = await api.req("POST", "/v1/bulk/cancel", { body: { tags: ["t"], cursor: first.body.nextCursor } });
    expect(second.body).toMatchObject({ changed: 3, more: false, nextCursor: null });
    expect((await api.conveyor.listJobs({ state: "waiting" })).items).toEqual([]);
  });

  it("stopped by the job quota before its first job, it still gives a cursor to go on with", async () => {
    api = await startApi();
    const ids = await jobs(api, 2);
    for (const id of ids) await api.conveyor.cancel(id);
    await api.system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 0 } }, api.clock.now());
    const stuck = await api.req("POST", "/v1/bulk/retry", { body: { tags: ["t"] } });
    expect(stuck.body).toMatchObject({ changed: 0, stoppedBy: "quota", more: true, nextCursor: expect.stringMatching(/^c1\./) });
    await api.system.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: null } }, api.clock.now());
    expect((await api.req("POST", "/v1/bulk/retry", { body: { tags: ["t"], cursor: stuck.body.nextCursor } })).body).toMatchObject({ changed: 2, more: false });
  });

  it("needs jobs:write to cancel or retry and admin to delete (or preview with jobs:read), and records the token in the audit log with the filter and counts", async () => {
    api = await startApi({ tokens: { reader: ["jobs:read"], writer: ["jobs:write"], admin: ["admin"] } });
    await jobs(api, 2);
    expect((await api.req("POST", "/v1/bulk/preview", { as: "reader", body: { tags: ["t"] } })).status).toBe(200);
    expect((await api.req("POST", "/v1/bulk/cancel", { as: "reader", body: { tags: ["t"] } })).status).toBe(403);
    const done = await api.req("POST", "/v1/bulk/cancel", { as: "writer", body: { tags: ["t"] }, headers: { "x-request-id": "bulk-req-1" } });
    expect(done.body).toMatchObject({ changed: 2 });
    expect((await api.req("POST", "/v1/bulk/delete", { as: "writer", body: { tags: ["t"] } })).status).toBe(403);
    expect((await api.req("POST", "/v1/bulk/delete", { as: "admin", body: { tags: ["t"] } })).body).toMatchObject({ changed: 2 });
    const audit = (await api.req("GET", "/v1/audit", { as: "admin" })).body.items.filter((e: { action: string }) => e.action.startsWith("jobs.bulk_"));
    expect(audit.map((e: { action: string; requestId: string | null }) => [e.action, e.requestId])).toEqual([
      ["jobs.bulk_delete", expect.any(String)],
      ["jobs.bulk_cancel", "bulk-req-1"],
    ]);
    expect(audit[1]).toMatchObject({ actor: { kind: "tenant", tokenId: expect.any(String) }, targetId: done.body.id, details: { filter: { tags: ["t"], tagMatch: "all" }, changed: 2 } });
  });
});
