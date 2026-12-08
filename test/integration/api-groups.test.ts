// Concurrency groups over HTTP: group limits (set, read, list, remove), what a queue's full groups
// hold back, the key on jobs (enqueue, views, the list filter) and schedules, the audit detail, and
// why one job hasn't started (GET /v1/jobs/:id/explain).
// Scopes are checked route by route in api-auth.test.ts, tenant isolation in api-tenants.test.ts,
// and input limits in input-limits.test.ts.
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { INVALID_CURSOR } from "../../src/api/cursor.js";
import { DEPRECATION_HEADER } from "../../src/api/handlers/groups.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

let api: Api;
beforeEach(async () => {
  api = await startApi({ tokens: { admin: ["admin"], reader: ["jobs:read"], writer: ["jobs:write"], worker: ["workers"] } });
});
afterEach(async () => {
  await api.close();
});

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const ISO = new Date(T).toISOString();
const path = (queue: string, key: string) => `/v1/queues/${queue}/group-limit?key=${encodeURIComponent(key)}`;
const view = (queue: string, concurrencyKey: string, limit: number) => ({ queue, concurrencyKey, limit, createdAt: ISO, updatedAt: ISO });

describe("a group's limit: PUT, GET, DELETE /v1/queues/:name/group-limit?key=", () => {
  it("sets, reads, changes and removes a limit, for any key (the key travels in the query, so every character but NUL works)", async () => {
    for (const key of ["customer:42", "a/b", "a\\b", "..", ".", "ä 📨", "?&=#"]) {
      const set = await api.req("PUT", path("emails", key), { as: "admin", body: { limit: 2 } });
      expect({ key, status: set.status, body: set.body }).toEqual({ key, status: 200, body: view("emails", key, 2) });
      expect((await api.req("GET", path("emails", key), { as: "reader" })).body).toEqual(view("emails", key, 2));
      expect((await api.req("PUT", path("emails", key), { as: "admin", body: { limit: 5 } })).body).toEqual(view("emails", key, 5));
      expect((await api.req("DELETE", path("emails", key), { as: "admin" })).status).toBe(204);
      const gone = await api.req("GET", path("emails", key), { as: "reader" });
      expect({ key, status: gone.status, body: gone.body }).toEqual({ key, status: 404, body: errorBody("not_found", `queue emails has no limit for concurrency key ${JSON.stringify(key)}`) });
    }
  });

  it("removing a limit that isn't there is a 404, and changes nothing", async () => {
    const res = await api.req("DELETE", path("emails", "k"), { as: "admin" });
    expect(res.status).toBe(404);
    expect(res.body).toEqual(errorBody("not_found", 'queue emails has no limit for concurrency key "k"'));
  });

  it.each<[string, string, unknown, string]>([
    ["no key", "/v1/queues/emails/group-limit", { limit: 1 }, "key is required"],
    ["an empty key", "/v1/queues/emails/group-limit?key=", { limit: 1 }, "key must be 1-256 characters"],
    ["a key of 257 characters", path("emails", "k".repeat(257)), { limit: 1 }, "key must be 1-256 characters"],
    ["a NUL in the key", path("emails", "a\0b"), { limit: 1 }, "key must not contain NUL characters"],
    ["an invalid queue name", path("bad%20queue", "k"), { limit: 1 }, "invalid queue name"],
    ["no limit", path("emails", "k"), {}, "limit is required"],
    ["limit 0", path("emails", "k"), { limit: 0 }, "limit must be >= 1"],
    ["a negative limit", path("emails", "k"), { limit: -3 }, "limit must be >= 1"],
    ["a fractional limit", path("emails", "k"), { limit: 1.5 }, "limit must be an integer"],
    ["a string limit", path("emails", "k"), { limit: "2" }, "limit must be an integer"],
    ["limit beyond the safe integers", path("emails", "k"), { limit: 2 ** 53 }, "limit must be a positive integer"],
    ["a non-object body", path("emails", "k"), [1], "body must be an object"],
  ])("PUT refuses %s with 400, storing nothing", async (_label, url, body, message) => {
    const res = await api.req("PUT", url, { as: "admin", body });
    expect(res.status).toBe(400);
    expect(res.body).toEqual(errorBody("validation_error", message));
    expect((await api.conveyor.listGroupLimits()).items).toEqual([]);
  });

  // maxActive: the limit's deprecated name, accepted until the next minor release.
  describe("the deprecated maxActive", () => {
    const NOTE = 'maxActive is deprecated: send "limit" (maxActive is accepted until the next minor release)';

    it("is accepted for limit, with a deprecation header; the response (and what is stored) uses limit", async () => {
      const res = await api.req("PUT", path("emails", "k"), { as: "admin", body: { maxActive: 3 } });
      expect(res.status).toBe(200);
      expect(res.body).toEqual(view("emails", "k", 3));
      expect(res.body).not.toHaveProperty("maxActive");
      expect(res.headers.get(DEPRECATION_HEADER)).toBe(NOTE);
      expect(await api.conveyor.getGroupLimit("emails", "k")).toMatchObject({ limit: 3 });
      // The new name: no header.
      const current = await api.req("PUT", path("emails", "k"), { as: "admin", body: { limit: 4 } });
      expect(current.body).toEqual(view("emails", "k", 4));
      expect(current.headers.get(DEPRECATION_HEADER)).toBeNull();
    });

    it("both names with the same value: accepted (with the header)", async () => {
      const res = await api.req("PUT", path("emails", "k"), { as: "admin", body: { limit: 2, maxActive: 2 } });
      expect(res.status).toBe(200);
      expect(res.body).toEqual(view("emails", "k", 2));
      expect(res.headers.get(DEPRECATION_HEADER)).toBe(NOTE);
    });

    it.each<[string, unknown, string]>([
      ["both names with different values", { limit: 2, maxActive: 3 }, "limit (2) and maxActive (3) differ: send only limit (maxActive is its deprecated name)"],
      ["maxActive 0", { maxActive: 0 }, "maxActive must be >= 1"],
      ["a string maxActive", { maxActive: "2" }, "maxActive must be an integer"],
      ["a valid maxActive next to an invalid limit", { limit: 0, maxActive: 2 }, "limit must be >= 1"],
      ["maxActive beyond the safe integers", { maxActive: 2 ** 53 }, "limit must be a positive integer"],
    ])("refuses %s with 400, storing nothing", async (_label, body, message) => {
      const res = await api.req("PUT", path("emails", "k"), { as: "admin", body });
      expect(res.status).toBe(400);
      expect(res.body).toEqual(errorBody("validation_error", message));
      expect((await api.conveyor.listGroupLimits()).items).toEqual([]);
    });

    it("a null maxActive is as if it were absent (as for every optional field)", async () => {
      const res = await api.req("PUT", path("emails", "k"), { as: "admin", body: { limit: 2, maxActive: null } });
      expect(res.body).toEqual(view("emails", "k", 2));
      expect(res.headers.get(DEPRECATION_HEADER)).toBeNull();
    });
  });

  it("GET and DELETE check the key the same way", async () => {
    for (const method of ["GET", "DELETE"]) {
      expect((await api.req(method, "/v1/queues/emails/group-limit", { as: "admin" })).body).toEqual(errorBody("validation_error", "key is required"));
      expect((await api.req(method, path("emails", "k".repeat(257)), { as: "admin" })).body).toEqual(errorBody("validation_error", "key must be 1-256 characters"));
    }
  });

  it("changing a limit needs admin (as the queue settings do); reading it needs jobs:read", async () => {
    expect((await api.req("PUT", path("emails", "k"), { as: "writer", body: { limit: 1 } })).status).toBe(403);
    expect((await api.req("PUT", path("emails", "k"), { as: "admin", body: { limit: 1 } })).status).toBe(200);
    expect((await api.req("DELETE", path("emails", "k"), { as: "reader" })).status).toBe(403);
    expect((await api.req("GET", path("emails", "k"), { as: "worker" })).status).toBe(403);
    expect((await api.req("GET", path("emails", "k"), { as: "reader" })).status).toBe(200);
  });

  it("every change is audited with the token and the limit before and after (detail), shown by GET /v1/audit", async () => {
    await api.req("PUT", path("emails", "k"), { as: "admin", body: { limit: 2 }, headers: { "x-request-id": "req-1" } });
    await api.req("PUT", path("emails", "k"), { as: "admin", body: { limit: 4 } });
    await api.req("DELETE", path("emails", "k"), { as: "admin" });
    const audit = await api.req("GET", "/v1/audit", { as: "admin" });
    expect(audit.body.items.filter((e: { action: string }) => e.action.startsWith("group_limit.")).map((e: Record<string, unknown>) => [e.action, e.targetId, e.detail])).toEqual([
      ["group_limit.delete", "emails", { concurrencyKey: "k", before: 4, after: null }],
      ["group_limit.set", "emails", { concurrencyKey: "k", before: 2, after: 4 }],
      ["group_limit.set", "emails", { concurrencyKey: "k", before: null, after: 2 }],
    ]);
    const first = audit.body.items.find((e: { requestId: string | null }) => e.requestId === "req-1");
    expect(first).toMatchObject({ actor: { kind: "tenant", tokenId: expect.any(String) }, action: "group_limit.set" });
    // Other actions have no detail.
    await api.req("POST", "/v1/queues/emails/pause", { as: "admin" });
    expect((await api.req("GET", "/v1/audit?limit=1", { as: "admin" })).body.items[0]).toMatchObject({ action: "queue.pause", detail: null });
  });
});

describe("GET /v1/group-limits", () => {
  it("lists the tenant's limits in queue then key order, filtered by ?queue=, paged with signed cursors", async () => {
    for (const [queue, key] of [["b", "x"], ["a", "z"], ["a", "y"], ["c", "a"]]) await api.conveyor.setGroupLimit(queue!, key!, 1);
    const all = await api.req("GET", "/v1/group-limits", { as: "reader" });
    expect(all.body).toEqual({ items: [view("a", "y", 1), view("a", "z", 1), view("b", "x", 1), view("c", "a", 1)], nextCursor: null });
    const seen: string[] = [];
    let cursor: string | null = null;
    do {
      const page: { body: { items: { queue: string; concurrencyKey: string }[]; nextCursor: string | null } } = await api.req("GET", `/v1/group-limits?limit=3${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`, { as: "reader" });
      seen.push(...page.body.items.map((l) => `${l.queue}/${l.concurrencyKey}`));
      cursor = page.body.nextCursor;
      if (cursor) expect(cursor).toMatch(/^c1\./); // opaque, signed
    } while (cursor);
    expect(seen).toEqual(["a/y", "a/z", "b/x", "c/a"]);
    const onlyA = await api.req("GET", "/v1/group-limits?queue=a&limit=1", { as: "reader" });
    expect(onlyA.body.items).toEqual([view("a", "y", 1)]);
    const next = await api.req("GET", `/v1/group-limits?queue=a&limit=1&cursor=${encodeURIComponent(onlyA.body.nextCursor)}`, { as: "reader" });
    expect(next.body).toEqual({ items: [view("a", "z", 1)], nextCursor: null });
    // A cursor works only with the filters it was issued for, and a raw position isn't one.
    expect((await api.req("GET", `/v1/group-limits?queue=b&cursor=${encodeURIComponent(onlyA.body.nextCursor)}`, { as: "reader" })).body).toEqual(errorBody("validation_error", INVALID_CURSOR));
    expect((await api.req("GET", `/v1/group-limits?cursor=${encodeURIComponent(JSON.stringify(["a", "y"]))}`, { as: "reader" })).status).toBe(400);
    expect((await api.req("GET", "/v1/group-limits?queue=bad%20queue", { as: "reader" })).body).toEqual(errorBody("validation_error", "invalid queue name"));
    expect((await api.req("GET", "/v1/group-limits?limit=0", { as: "reader" })).status).toBe(400);
  });
});

describe("GET /v1/queues/:name/held", () => {
  it("shows each full group with its waiting jobs counted, up to the caps, and nothing for groups with room", async () => {
    await api.conveyor.setGroupLimit("emails", "full", 1);
    await api.conveyor.setGroupLimit("emails", "roomy", 3);
    for (const key of ["full", "full", "full", "roomy", "roomy"]) await api.conveyor.enqueue({ queue: "emails", name: "x", concurrencyKey: key });
    await api.conveyor.enqueue({ queue: "emails", name: "x" });
    for (let i = 0; i < 3; i++) await api.broker.claim(["emails"], "w"); // full: 1 running, 2 waiting; roomy: 2 running; the unkeyed one
    const res = await api.req("GET", "/v1/queues/emails/held", { as: "reader" });
    expect(res.body).toEqual({ queue: "emails", groups: [{ concurrencyKey: "full", limit: 1, active: 1, waiting: 2, waitingCapped: false }], truncated: false });
    expect((await api.req("GET", "/v1/queues/emails/held?countCap=1", { as: "reader" })).body.groups).toEqual([
      { concurrencyKey: "full", limit: 1, active: 1, waiting: 1, waitingCapped: true },
    ]);
    expect((await api.req("GET", "/v1/queues/never-seen/held", { as: "reader" })).body).toEqual({ queue: "never-seen", groups: [], truncated: false });
  });

  it.each<[string, string]>([
    ["?limit=0", "limit must be a whole number from 1 to 500"],
    ["?limit=501", "limit must be a whole number from 1 to 500"],
    ["?limit=abc", "limit must be a whole number"],
    ["?countCap=0", "countCap must be a whole number from 1 to 100000"],
    ["?countCap=100001", "countCap must be a whole number from 1 to 100000"],
    ["?countCap=-1", "countCap must be a whole number"],
  ])("refuses %s with 400", async (query, message) => {
    const res = await api.req("GET", `/v1/queues/emails/held${query}`, { as: "reader" });
    expect(res.status).toBe(400);
    expect(res.body).toEqual(errorBody("validation_error", message));
  });
});

describe("the key on jobs and schedules", () => {
  it("POST /v1/jobs, /v1/jobs/bulk and /v1/flows take a concurrencyKey (or null), and every job view shows it", async () => {
    const one = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", concurrencyKey: "customer:1" } });
    expect(one.status).toBe(201);
    expect(one.body.concurrencyKey).toBe("customer:1");
    expect((await api.req("GET", `/v1/jobs/${one.body.id}`, { as: "reader" })).body.concurrencyKey).toBe("customer:1");
    const bulk = await api.req("POST", "/v1/jobs/bulk", { as: "writer", body: { jobs: [{ queue: "q", name: "x", concurrencyKey: "a" }, { queue: "q", name: "x", concurrencyKey: null }, { queue: "q", name: "x" }] } });
    expect(bulk.body.jobs.map((j: { concurrencyKey: string | null }) => j.concurrencyKey)).toEqual(["a", null, null]);
    const flow = await api.req("POST", "/v1/flows", { as: "writer", body: { jobs: [{ key: "one", queue: "q", name: "x", concurrencyKey: "api:stripe" }] } });
    expect(flow.body.jobs[0].concurrencyKey).toBe("api:stripe");
  });

  it.each<[string, unknown, string]>([
    ["an empty key", "", "concurrencyKey must be 1-256 characters"],
    ["a key of 257 characters", "k".repeat(257), "concurrencyKey must be 1-256 characters"],
    ["a NUL in the key", "a\0b", "concurrencyKey must not contain NUL characters"],
    ["a number", 42, "concurrencyKey must be a string"],
  ])("POST /v1/jobs (and bulk, and flows) refuse %s with 400", async (_label, concurrencyKey, message) => {
    const one = await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", concurrencyKey } });
    expect(one.body).toEqual(errorBody("validation_error", message));
    const bulk = await api.req("POST", "/v1/jobs/bulk", { as: "writer", body: { jobs: [{ queue: "q", name: "x" }, { queue: "q", name: "x", concurrencyKey }] } });
    expect(bulk.body).toEqual(errorBody("validation_error", message));
    const flow = await api.req("POST", "/v1/flows", { as: "writer", body: { jobs: [{ key: "a", queue: "q", name: "x", concurrencyKey }] } });
    expect(flow.status).toBe(400);
    expect(flow.body.error.message).toContain(message);
    expect((await api.conveyor.listJobs({})).items).toEqual([]);
  });

  it("GET /v1/jobs?concurrencyKey= filters, with a cursor bound to it", async () => {
    const a1 = (await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", concurrencyKey: "a" } })).body;
    await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", concurrencyKey: "b" } });
    const a2 = (await api.req("POST", "/v1/jobs", { as: "writer", body: { queue: "q", name: "x", concurrencyKey: "a" } })).body;
    const first = await api.req("GET", "/v1/jobs?concurrencyKey=a&limit=1", { as: "reader" });
    expect(first.body.items.map((j: { id: string }) => j.id)).toEqual([a2.id]);
    const second = await api.req("GET", `/v1/jobs?concurrencyKey=a&limit=1&cursor=${encodeURIComponent(first.body.nextCursor)}`, { as: "reader" });
    expect(second.body.items.map((j: { id: string }) => j.id)).toEqual([a1.id]);
    expect((await api.req("GET", `/v1/jobs?concurrencyKey=b&cursor=${encodeURIComponent(first.body.nextCursor)}`, { as: "reader" })).body).toEqual(errorBody("validation_error", INVALID_CURSOR));
    expect((await api.req("GET", "/v1/jobs?concurrencyKey=", { as: "reader" })).body).toEqual(errorBody("validation_error", "concurrencyKey must be 1-256 characters"));
  });

  it("schedules take a concurrencyKey (null removes it on PATCH), show it, and give it to their jobs", async () => {
    const created = await api.req("POST", "/v1/schedules", { as: "admin", body: { name: "s", queue: "q", jobName: "x", cron: "* * * * *", concurrencyKey: "customer:1" } });
    expect(created.status).toBe(201);
    expect(created.body.concurrencyKey).toBe("customer:1");
    const run = await api.req("POST", `/v1/schedules/${created.body.id}/trigger`, { as: "writer" });
    expect((await api.req("GET", `/v1/jobs/${run.body.jobId}`, { as: "reader" })).body.concurrencyKey).toBe("customer:1");
    expect((await api.req("PATCH", `/v1/schedules/${created.body.id}`, { as: "admin", body: { concurrencyKey: "customer:2" } })).body.concurrencyKey).toBe("customer:2");
    expect((await api.req("PATCH", `/v1/schedules/${created.body.id}`, { as: "admin", body: { cron: "5 * * * *" } })).body.concurrencyKey).toBe("customer:2");
    expect((await api.req("PATCH", `/v1/schedules/${created.body.id}`, { as: "admin", body: { concurrencyKey: null } })).body.concurrencyKey).toBeNull();
    expect((await api.req("GET", `/v1/schedules/${created.body.id}`, { as: "reader" })).body.concurrencyKey).toBeNull();
    expect((await api.req("POST", "/v1/schedules", { as: "admin", body: { name: "t", queue: "q", jobName: "x", cron: "* * * * *", concurrencyKey: "" } })).body).toEqual(
      errorBody("validation_error", "concurrencyKey must be 1-256 characters"),
    );
  });
});

describe("GET /v1/jobs/:id/explain", () => {
  it("says why a job hasn't started: each reason with a stable code, a message, whether it blocks, and its numbers; and whether it can be claimed now", async () => {
    await api.conveyor.setGroupLimit("emails", "customer:1", 1);
    await api.conveyor.enqueue({ queue: "emails", name: "x", concurrencyKey: "customer:1", priority: 5 });
    await api.broker.claim(["emails"], "w");
    const held = await api.conveyor.enqueue({ queue: "emails", name: "x", concurrencyKey: "customer:1" });
    const res = await api.req("GET", `/v1/jobs/${held.id}/explain`, { as: "reader" });
    expect(res.status).toBe(200);
    expect(res.body).toEqual({
      jobId: held.id,
      state: "waiting",
      queue: "emails",
      concurrencyKey: "customer:1",
      claimable: false,
      reasons: [
        {
          code: "group_full",
          message: 'Its concurrency group (queue emails, key "customer:1") is full: 1 of 1 running. Claims pass over the group\'s jobs until one of them finishes (or the limit is raised).',
          blocking: true,
          details: { concurrencyKey: "customer:1", active: 1, limit: 1 },
        },
      ],
      checkedAt: ISO,
    });
    // Room in the group again: it can be claimed, with notes only.
    await api.conveyor.setGroupLimit("emails", "customer:1", 2);
    const ready = (await api.req("GET", `/v1/jobs/${held.id}/explain`, { as: "reader" })).body;
    expect(ready.claimable).toBe(true);
    expect(ready.reasons.map((r: { code: string; blocking: boolean }) => [r.code, r.blocking])).toEqual([["ready", false], ["workers", false]]);
  });

  it("an unknown job is a 404; it needs jobs:read", async () => {
    expect((await api.req("GET", "/v1/jobs/nope/explain", { as: "reader" })).status).toBe(404);
    const job = await api.conveyor.enqueue({ queue: "emails", name: "x" });
    expect((await api.req("GET", `/v1/jobs/${job.id}/explain`, { as: "worker" })).status).toBe(403);
    expect((await api.req("GET", `/v1/jobs/${job.id}/explain`, { as: "writer" })).status).toBe(403);
  });
});
