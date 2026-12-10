// The circuit breaker's settings against hostile input, and the limit on how many queues of a
// tenant may have one (breakerMaxQueues, CONVEYOR_BREAKER_MAX_QUEUES, default 1000).
//
// - Hostile input is refused with a 400 (the CLI: exit 1) and a clear message that never echoes
//   more than a short prefix of what was sent, and changes nothing: no settings, no state, no
//   queue row, no audit entry, no event.
// - The limit: one more breaker than allowed is refused with a 409 (ConflictError), changing
//   nothing; turning one off frees its slot; each tenant has its own. On a real server
//   (CONVEYOR_TEST_DATABASE_URL), many connections turning breakers on at once never pass it.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createToken } from "../../src/api/auth.js";
import { main } from "../../src/cli/index.js";
import { DEFAULT_BREAKER, DEFAULT_BREAKER_MAX_QUEUES } from "../../src/core/breaker.js";
import { DEFAULT_CONFIG, loadConfig } from "../../src/core/config.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ConflictError } from "../../src/core/errors.js";
import { DEFAULT_TENANT, tenantId, type TenantId } from "../../src/core/tenant.js";
import type { Db, Queryable } from "../../src/storage/postgres/db.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { Store } from "../../src/storage/store.js";
import { ManualClock } from "../../src/util/clock.js";
import { MAX_SHOWN_CHARS } from "../../src/util/text.js";
import { tempDir } from "../helpers.js";
import { testSchema } from "../pg-schemas.js";
import { pgliteSpec, postgresSpec, sqliteFileSpec, TEST_DATABASE_URL, type StoreHarness, type StoreSpec } from "../store-specs.js";
import { errorBody, startApi, type Api } from "./api-harness.js";

const T = Date.UTC(2026, 0, 5, 12, 0, 0);
const LONG = 500_000;
/** How a long value shows in a message: its first MAX_SHOWN_CHARS characters and its length. */
const cut = (text: string) => `${text.slice(0, MAX_SHOWN_CHARS)}... (${text.length} characters)`;
const range = (key: string, min: number, max: number, got: string) => `breaker.${key} must be an integer from ${min} to ${max}, got ${got}`;
const rate = (got: string) => `breaker.failureRate must be a number greater than 0 and at most 1, got ${got}`;

/** Hostile settings bodies, and the message each gets (as JSON text, so any JSON can be sent). */
const HOSTILE: [label: string, body: string, message: string][] = [
  ["a failure rate above 1", '{"failureRate": 1.5}', rate("1.5")],
  ["a negative failure rate", '{"failureRate": -0.1}', rate("-0.1")],
  ["a failure rate of 0", '{"failureRate": 0}', rate("0")],
  ["a failure rate of -0", '{"failureRate": -0}', rate("0")],
  ["a failure rate too large to be a number", '{"failureRate": 1e309}', rate("Infinity")],
  ["a failure rate that isn't a number", '{"failureRate": "high"}', rate("high")],
  ["a failure rate that is true", '{"failureRate": true}', rate("true")],
  ["a failure rate that is null", '{"failureRate": null}', rate("null")],
  ["a failure rate that is an object", '{"failureRate": {"$gt": 0}}', rate('{"$gt":0}')],
  ["a negative minimum of calls", '{"minCalls": -1}', range("minCalls", 1, 1_000_000, "-1")],
  ["a fractional minimum of calls", '{"minCalls": 2.5}', range("minCalls", 1, 1_000_000, "2.5")],
  ["a minimum of calls of 0", '{"minCalls": 0}', range("minCalls", 1, 1_000_000, "0")],
  ["a window of 0", '{"windowMs": 0}', range("windowMs", 1_000, 86_400_000, "0")],
  ["a negative window", '{"windowMs": -60000}', range("windowMs", 1_000, 86_400_000, "-60000")],
  ["a cool-down of 0", '{"cooldownMs": 0}', range("cooldownMs", 1_000, 86_400_000, "0")],
  ["a negative cool-down", '{"cooldownMs": -5}', range("cooldownMs", 1_000, 86_400_000, "-5")],
  ["a maximum cool-down below the cool-down", '{"cooldownMs": 60000, "maxCooldownMs": 30000}', "breaker.maxCooldownMs (30000) must be at least breaker.cooldownMs (60000)"],
  ["a maximum cool-down below the current cool-down", '{"maxCooldownMs": 10000}', `breaker.maxCooldownMs (10000) must be at least breaker.cooldownMs (${DEFAULT_BREAKER.cooldownMs})`],
  ["probes of 0", '{"probes": 0}', range("probes", 1, 100, "0")],
  ["probes of -3", '{"probes": -3}', range("probes", 1, 100, "-3")],
  ["an array body", "[1, 2]", "body must be an object"],
  ["a string body", '"on"', "body must be an object"],
  ["a number body", "5", "body must be an object"],
  ["a null body", "null", "body must be an object"],
  ["a body that isn't JSON", '{"probes": 3', "invalid JSON body"],
  ["an unknown field", '{"threshold": 0.5}', "unknown breaker setting threshold"],
  ["an unknown field next to a valid one", '{"probes": 2, "enabled": true}', "unknown breaker setting enabled"],
  ["__proto__", '{"__proto__": {"probes": 0}}', "unknown breaker setting __proto__"],
  ["constructor", '{"constructor": {"prototype": {}}}', "unknown breaker setting constructor"],
  ["a very long string as a setting", JSON.stringify({ failureRate: "9".repeat(LONG) }), rate(cut("9".repeat(LONG)))],
  ["a very long field name", JSON.stringify({ ["k".repeat(LONG)]: 1 }), `unknown breaker setting ${cut("k".repeat(LONG))}`],
  ["a very long array", JSON.stringify({ probes: Array(100_000).fill(1) }), range("probes", 1, 100, cut(JSON.stringify(Array(100_000).fill(1))))],
];

describe("hostile input through the API: 400, a clear (and short) message, nothing changed", () => {
  let api: Api;
  beforeEach(async () => {
    api = await startApi({ tokens: { admin: ["admin"] } });
    // A queue with a breaker (open), and one never configured.
    expect((await api.req("PUT", "/v1/queues/q/breaker", { as: "admin", body: { minCalls: 1 } })).status).toBe(200);
    await api.req("POST", "/v1/jobs", { as: "admin", body: { queue: "q", name: "x" } });
    const lease = await api.broker.claim(["q"], "w");
    await api.broker.fail(lease!.job.id, lease!.token, "down");
  });
  afterEach(async () => {
    await api.close();
  });

  /** Everything a refused change could have touched. */
  async function snapshot() {
    return {
      queues: await api.store.listQueues(),
      breakers: [await api.store.getBreaker("q"), await api.store.getBreaker("fresh")],
      audit: (await api.store.listAudit({})).items,
      events: await api.system.listEvents(),
    };
  }

  it.each(HOSTILE)("PUT /v1/queues/:name/breaker with %s", async (_label, body, message) => {
    const before = await snapshot();
    for (const queue of ["q", "fresh"]) {
      const res = await api.req("PUT", `/v1/queues/${queue}/breaker`, { as: "admin", body });
      expect({ queue, status: res.status, body: res.body }).toEqual({ queue, status: 400, body: errorBody(expect.any(String) as never, message) });
      expect(["validation_error", "bad_request"]).toContain(res.body.error.code);
      // Short whatever was sent: a message never carries the request back.
      expect(res.text.length).toBeLessThan(400);
    }
    expect(await snapshot()).toEqual(before);
  });

  it("a queue name that isn't one (too long, or with characters a queue name can't have): 400 on every breaker route, nothing changed", async () => {
    const before = await snapshot();
    for (const name of ["q".repeat(10_000), "no%20spaces", "-leading-dash", "x".repeat(129)]) {
      for (const [method, path, body] of [
        ["GET", `/v1/queues/${name}/breaker`, undefined],
        ["PUT", `/v1/queues/${name}/breaker`, {}],
        ["DELETE", `/v1/queues/${name}/breaker`, undefined],
        ["POST", `/v1/queues/${name}/breaker/force-open`, undefined],
        ["POST", `/v1/queues/${name}/breaker/reset`, undefined],
      ] as const) {
        const res = await api.req(method, path, { as: "admin", body });
        expect({ path: path.slice(0, 40), status: res.status, body: res.body }).toEqual({ path: path.slice(0, 40), status: 400, body: errorBody("validation_error", "invalid queue name") });
      }
    }
    expect(await snapshot()).toEqual(before);
  });

  it("a body past the server's body limit is refused before it is read (413), like on every route; nothing changed", async () => {
    const before = await snapshot();
    const res = await api.req("PUT", "/v1/queues/q/breaker", { as: "admin", body: JSON.stringify({ failureRate: "9".repeat(2 * 1024 * 1024) }) });
    expect({ status: res.status, body: res.body }).toEqual({ status: 413, body: errorBody("bad_request", `body exceeds ${4 * 256 * 1024} bytes`) });
    expect(await snapshot()).toEqual(before);
  });

  it("a valid change still goes through after all of that", async () => {
    const res = await api.req("PUT", "/v1/queues/q/breaker", { as: "admin", body: { probes: 2 } });
    expect(res.body).toMatchObject({ queue: "q", settings: { probes: 2, minCalls: 1, cooldownMs: DEFAULT_BREAKER.cooldownMs }, state: "open" });
  });
});

describe("hostile input through the CLI: exit 1, a clear (and short) message, nothing changed", () => {
  let tmp: ReturnType<typeof tempDir>;
  let db: string;
  beforeEach(async () => {
    tmp = tempDir();
    db = tmp.file();
    for (const v of ["CONVEYOR_DB", "CONVEYOR_LOG_LEVEL", "CONVEYOR_DATABASE_URL", "CONVEYOR_AUTO_MIGRATE", "CONVEYOR_BREAKER_MAX_QUEUES"]) vi.stubEnv(v, "");
    expect((await cli("breaker-set", "q", "--min-calls", "1")).code).toBe(0);
    expect((await cli("breaker-open", "q")).code).toBe(0);
  });
  afterEach(() => {
    vi.unstubAllEnvs();
    tmp.cleanup();
  });

  async function cli(...args: string[]) {
    const out: string[] = [];
    const err: string[] = [];
    const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
    const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
    try {
      const code = await main([...args, "--db", db]);
      return { code, stdout: out.join(""), stderr: err.join("") };
    } finally {
      o.mockRestore();
      e.mockRestore();
    }
  }
  async function snapshot() {
    const store = new SqliteStore(db);
    try {
      const s = store.forTenant(DEFAULT_TENANT);
      return { queues: await s.listQueues(), breakers: [await s.getBreaker("q"), await s.getBreaker("fresh")], audit: (await s.listAudit({})).items, events: await store.listEvents() };
    } finally {
      await store.close();
    }
  }
  const usage = (message: string) => `error: ${message}\nrun \`conveyor --help\` for usage\n`;
  const refused = (message: string) => `error: ${message}\n`;

  const CASES: [label: string, args: string[], stderr: string][] = [
    ["a failure rate above 1", ["--failure-rate", "1.5"], refused(rate("1.5"))],
    ["a failure rate of 0", ["--failure-rate", "0"], refused(rate("0"))],
    ["a negative failure rate", ["--failure-rate=-0.1"], usage('--failure-rate must be a number, got "-0.1"')],
    ["a failure rate that isn't a number", ["--failure-rate", "high"], usage('--failure-rate must be a number, got "high"')],
    ["a failure rate in exponent form", ["--failure-rate", "1e-1"], usage('--failure-rate must be a number, got "1e-1"')],
    ["a negative minimum of calls", ["--min-calls=-1"], refused(range("minCalls", 1, 1_000_000, "-1"))],
    ["a fractional minimum of calls", ["--min-calls", "2.5"], usage('--min-calls must be an integer, got "2.5"')],
    ["a window of 0", ["--window", "0"], refused(range("windowMs", 1_000, 86_400_000, "0"))],
    ["a negative window", ["--window=-1000"], refused(range("windowMs", 1_000, 86_400_000, "-1000"))],
    ["a cool-down of 0", ["--cooldown", "0"], refused(range("cooldownMs", 1_000, 86_400_000, "0"))],
    ["a negative cool-down", ["--cooldown=-5"], refused(range("cooldownMs", 1_000, 86_400_000, "-5"))],
    ["a maximum cool-down below the cool-down", ["--cooldown", "60000", "--max-cooldown", "30000"], refused("breaker.maxCooldownMs (30000) must be at least breaker.cooldownMs (60000)")],
    ["probes of 0", ["--probes", "0"], refused(range("probes", 1, 100, "0"))],
    ["a very long failure rate", ["--failure-rate", "9".repeat(LONG) + "x"], usage(`--failure-rate must be a number, got "${cut("9".repeat(LONG) + "x")}"`)],
    ["a very long number of probes", ["--probes", "9".repeat(LONG)], refused(range("probes", 1, 100, "Infinity"))],
  ];

  it.each(CASES)("breaker-set with %s", async (_label, args, stderr) => {
    const before = await snapshot();
    for (const queue of ["q", "fresh"]) expect({ queue, ...(await cli("breaker-set", queue, ...args)) }).toEqual({ queue, code: 1, stdout: "", stderr });
    expect(await snapshot()).toEqual(before);
  });

  it("an unknown flag, a dash-leading value without =, and a queue name that isn't one: exit 1, nothing changed", async () => {
    const before = await snapshot();
    const unknown = await cli("breaker-set", "q", "--threshold", "1");
    expect(unknown).toMatchObject({ code: 1, stdout: "" });
    expect(unknown.stderr).toContain("Unknown option '--threshold'");
    const ambiguous = await cli("breaker-set", "q", "--min-calls", "-5");
    expect(ambiguous).toMatchObject({ code: 1, stdout: "" });
    expect(ambiguous.stderr).toContain("Option '--min-calls' argument is ambiguous");
    for (const cmd of ["breaker", "breaker-set", "breaker-open", "breaker-reset", "breaker-off"]) {
      const res = await cli(cmd, "q".repeat(10_000));
      expect({ cmd, ...res }).toEqual({ cmd, code: 1, stdout: "", stderr: refused("invalid queue name") });
    }
    expect(await snapshot()).toEqual(before);
  });
});

describe("CONVEYOR_BREAKER_MAX_QUEUES", () => {
  it("is a regular setting: 1000 by default (DEFAULT_CONFIG), a whole number from 1 to 1,000,000", () => {
    expect(DEFAULT_BREAKER_MAX_QUEUES).toBe(1000);
    expect(DEFAULT_CONFIG.breakerMaxQueues).toBe(1000);
    expect(loadConfig({}).breakerMaxQueues).toBe(1000);
    expect(loadConfig({ CONVEYOR_BREAKER_MAX_QUEUES: "25" }).breakerMaxQueues).toBe(25);
    expect(loadConfig({ CONVEYOR_BREAKER_MAX_QUEUES: "" }).breakerMaxQueues).toBe(1000);
    for (const raw of ["0", "-1", "1.5", "ten", "1000001", "1e3"]) {
      expect(() => loadConfig({ CONVEYOR_BREAKER_MAX_QUEUES: raw })).toThrow(`CONVEYOR_BREAKER_MAX_QUEUES must be an integer from 1 to 1000000, got ${raw}`);
    }
    expect(() => new Conveyor({ store: new SqliteStore(), config: { breakerMaxQueues: 0 } })).toThrow("breakerMaxQueues must be an integer from 1 to 1000000, got 0");
  });
});

const specs: StoreSpec[] = [sqliteFileSpec, pgliteSpec(), ...(TEST_DATABASE_URL ? [postgresSpec(TEST_DATABASE_URL)] : [])];

for (const spec of specs) {
  describe(`the limit of queues with a breaker per tenant: ${spec.name}`, () => {
    let h: StoreHarness;
    let system: Store;
    beforeAll(async () => {
      await spec.prepare?.();
    }, 120_000);
    afterAll(async () => {
      await spec.teardown?.();
    });
    beforeEach(async () => {
      h = await spec.create();
      system = h.store;
      await system.migrate();
    });
    afterEach(async () => {
      await h.cleanup();
    });
    const conveyorWith = (breakerMaxQueues?: number, tenant?: TenantId) => new Conveyor({ store: system, tenant, clock: new ManualClock(T), config: breakerMaxQueues === undefined ? {} : { breakerMaxQueues } });

    it("one more than the limit is refused (ConflictError) and changes nothing; turning one off frees a slot", async () => {
      const c = conveyorWith(3);
      for (const q of ["a", "b", "c"]) await c.setBreaker(q, {});
      await c.forceOpenBreaker("c");
      const before = { queues: await c.store.listQueues(), breakers: await c.store.getBreaker("d"), events: (await system.sequenceEvents(1000), await system.listEvents()), audit: (await c.store.listAudit({})).items };
      await expect(c.setBreaker("d", {})).rejects.toThrow(ConflictError);
      await expect(c.setBreaker("d", {})).rejects.toThrow("queue d can't have a circuit breaker: this tenant has the most queues with one it may have (3); turn one off first");
      // On a queue that had settings already (a concurrency limit), too: those are kept as they were.
      await c.updateQueue("e", { concurrency: 2 });
      await expect(c.updateQueue("e", { concurrency: 5, breaker: {} })).rejects.toThrow(ConflictError);
      expect(await c.queueSettings("e")).toMatchObject({ concurrency: 2, breaker: null });
      const after = { queues: (await c.store.listQueues()).filter((q) => q.name !== "e"), breakers: await c.store.getBreaker("d"), events: (await system.sequenceEvents(1000), await system.listEvents()).filter((e) => e.queue !== "e"), audit: (await c.store.listAudit({})).items.filter((a) => a.targetId !== "e") };
      expect(after).toEqual(before);
      // Turning one off (an open one: it records its close) frees its slot.
      await c.removeBreaker("c");
      expect((await c.setBreaker("d", {})).state).toBe("closed");
      await expect(c.setBreaker("c", {})).rejects.toThrow(ConflictError);
    });

    it("at the limit, the breakers there can still be changed, forced open, reset and turned off", async () => {
      const c = conveyorWith(2);
      for (const q of ["a", "b"]) await c.setBreaker(q, {});
      expect((await c.setBreaker("a", { probes: 5 })).settings.probes).toBe(5);
      expect((await c.forceOpenBreaker("b")).state).toBe("forced_open");
      expect((await c.resetBreaker("b")).state).toBe("closed");
      await c.updateQueue("a", { concurrency: 3 });
      await c.removeBreaker("a");
      expect(await c.breaker("a")).toBeNull();
    });

    it("a limit lowered below what a tenant has keeps its breakers working, and refuses new ones until it is under", async () => {
      for (const q of ["a", "b", "c"]) await conveyorWith(10).setBreaker(q, {});
      const c = conveyorWith(2);
      expect((await c.setBreaker("a", { minCalls: 5 })).settings.minCalls).toBe(5);
      await expect(c.setBreaker("d", {})).rejects.toThrow(ConflictError);
      await c.removeBreaker("a");
      await expect(c.setBreaker("d", {})).rejects.toThrow(ConflictError); // two left: at the limit
      await c.removeBreaker("b");
      expect((await c.setBreaker("d", {})).state).toBe("closed");
    });

    it("each tenant has its own limit's worth: one tenant at its limit doesn't hold another back", async () => {
      for (const id of ["acme", "bravo"]) await system.insertTenant({ id: tenantId(id), name: id, status: "active", createdAt: T, updatedAt: T });
      const acme = conveyorWith(2, tenantId("acme"));
      const bravo = conveyorWith(2, tenantId("bravo"));
      for (const q of ["a", "b"]) await acme.setBreaker(q, {});
      await expect(acme.setBreaker("c", {})).rejects.toThrow(ConflictError);
      for (const q of ["a", "b"]) await bravo.setBreaker(q, {});
      await expect(bravo.setBreaker("c", {})).rejects.toThrow(ConflictError);
      expect((await conveyorWith(2).setBreaker("c", {})).state).toBe("closed"); // the default tenant
    });

    it("the default limit is 1000", async () => {
      const c = conveyorWith();
      // The first 999 behind the store's back (the same rows updateQueue writes), the 1000th and 1001st through it.
      const raw = system instanceof SqliteStore ? undefined : (system as PostgresStore);
      if (raw) {
        await raw.db.query(
          `INSERT INTO "${raw.schema}".queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts,
             breaker_failure_rate, breaker_min_calls, breaker_window_ms, breaker_cooldown_ms, breaker_max_cooldown_ms, breaker_probes, created_at, updated_at, tenant_id)
           SELECT 'bulk-' || g, false, 0, 0, 0, 3, 0.5, 20, 60000, 30000, 600000, 3, 0, 0, 'default' FROM generate_series(1, 999) g`,
        );
      } else {
        (system as SqliteStore).db
          .prepare(
            `WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 999)
             INSERT INTO queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts,
               breaker_failure_rate, breaker_min_calls, breaker_window_ms, breaker_cooldown_ms, breaker_max_cooldown_ms, breaker_probes, created_at, updated_at, tenant_id)
             SELECT 'bulk-' || n, 0, 0, 0, 0, 3, 0.5, 20, 60000, 30000, 600000, 3, 0, 0, 'default' FROM g`,
          )
          .run();
      }
      expect((await c.setBreaker("the-1000th", {})).state).toBe("closed");
      await expect(c.setBreaker("the-1001st", {})).rejects.toThrow("(1000)");
    });
  });
}

describe("the limit through the API (409) and the CLI", () => {
  it("the API: 409 conflict past the limit, nothing changed; DELETE frees the slot", async () => {
    const api = await startApi({ tokens: { admin: ["admin"] }, config: { breakerMaxQueues: 2 } });
    try {
      for (const q of ["a", "b"]) expect((await api.req("PUT", `/v1/queues/${q}/breaker`, { as: "admin", body: {} })).status).toBe(200);
      const audit = (await api.store.listAudit({})).items.length;
      const res = await api.req("PUT", "/v1/queues/c/breaker", { as: "admin", body: { probes: 2 } });
      expect({ status: res.status, body: res.body }).toEqual({
        status: 409,
        body: errorBody("conflict", "queue c can't have a circuit breaker: this tenant has the most queues with one it may have (2); turn one off first"),
      });
      expect((await api.req("GET", "/v1/queues/c/breaker", { as: "admin" })).status).toBe(404);
      expect(await api.store.getQueue("c")).toBeUndefined();
      expect((await api.store.listAudit({})).items).toHaveLength(audit);
      expect((await api.req("DELETE", "/v1/queues/a/breaker", { as: "admin" })).status).toBe(204);
      expect((await api.req("PUT", "/v1/queues/c/breaker", { as: "admin", body: {} })).status).toBe(200);
    } finally {
      await api.close();
    }
  });

  it("the API: per tenant, from each tenant's own token", async () => {
    const api = await startApi({ tokens: { admin: ["admin"] }, config: { breakerMaxQueues: 1 } });
    try {
      const secret: Record<string, string> = {};
      for (const t of ["acme", "bravo"] as TenantId[]) {
        await api.system.insertTenant({ id: t, name: t, status: "active", createdAt: T, updatedAt: T });
        secret[t] = (await createToken(api.system.forTenant(t), "admin", ["admin"], T)).secret;
      }
      expect((await api.req("PUT", "/v1/queues/emails/breaker", { token: secret.acme, body: {} })).status).toBe(200);
      expect((await api.req("PUT", "/v1/queues/other/breaker", { token: secret.acme, body: {} })).status).toBe(409);
      expect((await api.req("PUT", "/v1/queues/emails/breaker", { token: secret.bravo, body: {} })).status).toBe(200);
      expect((await api.req("PUT", "/v1/queues/emails/breaker", { as: "admin", body: {} })).status).toBe(200);
    } finally {
      await api.close();
    }
  });

  it("the CLI: CONVEYOR_BREAKER_MAX_QUEUES holds it; exit 1 past it; breaker-off frees a slot", async () => {
    const tmp = tempDir();
    const db = tmp.file();
    for (const v of ["CONVEYOR_DB", "CONVEYOR_LOG_LEVEL", "CONVEYOR_DATABASE_URL", "CONVEYOR_AUTO_MIGRATE"]) vi.stubEnv(v, "");
    vi.stubEnv("CONVEYOR_BREAKER_MAX_QUEUES", "1");
    const cli = async (...args: string[]) => {
      const err: string[] = [];
      const o = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
      const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
      try {
        return { code: await main([...args, "--db", db]), stderr: err.join("") };
      } finally {
        o.mockRestore();
        e.mockRestore();
      }
    };
    try {
      expect(await cli("breaker-set", "a")).toEqual({ code: 0, stderr: "" });
      expect(await cli("breaker-set", "b")).toEqual({ code: 1, stderr: "error: queue b can't have a circuit breaker: this tenant has the most queues with one it may have (1); turn one off first\n" });
      expect(await cli("breaker-off", "a")).toEqual({ code: 0, stderr: "" });
      expect(await cli("breaker-set", "b")).toEqual({ code: 0, stderr: "" });
      vi.stubEnv("CONVEYOR_BREAKER_MAX_QUEUES", "zero");
      expect(await cli("breaker", "b")).toEqual({ code: 1, stderr: "error: CONVEYOR_BREAKER_MAX_QUEUES must be an integer from 1 to 1000000, got zero\n" });
    } finally {
      vi.unstubAllEnvs();
      tmp.cleanup();
    }
  });
});

describe.runIf(TEST_DATABASE_URL)("the limit with many connections at once, on a real PostgreSQL server", () => {
  const ROUNDS = 20;
  let admin: Db;
  const schemas: string[] = [];
  const open: PostgresStore[] = [];
  beforeAll(async () => {
    admin = await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
  });
  afterAll(async () => {
    for (const s of open) await s.close();
    for (const s of schemas) await admin.exec(`DROP SCHEMA IF EXISTS "${s}" CASCADE`);
    await admin.close();
  });

  /** Every statement in a transaction waits a random 0-2 ms first, as in postgres-races.test.ts. */
  function jittered(db: Db): Db {
    const wait = () => new Promise((r) => setTimeout(r, Math.random() * 2));
    const slow = (tx: Queryable): Queryable => ({ query: async (sql, params) => (await wait(), tx.query(sql, params)), exec: async (sql) => (await wait(), tx.exec(sql)) });
    return { ...db, transaction: (fn) => db.transaction((tx) => fn(slow(tx))) };
  }

  it(`eight connections turning sixteen breakers on at the same moment, limit 5: exactly 5 succeed, the rest get a ConflictError (${ROUNDS} rounds)`, async () => {
    const schema = testSchema("blim");
    schemas.push(schema);
    const stores: PostgresStore[] = [];
    for (let i = 0; i < 8; i++) stores.push(new PostgresStore({ db: jittered(await connectPg(TEST_DATABASE_URL!, { poolSize: 2 })), schema }));
    open.push(...stores);
    await stores[0]!.migrate();
    let overlapped = 0;
    for (let round = 0; round < ROUNDS; round++) {
      const tenant = tenantId(`t${round}`);
      await stores[0]!.insertTenant({ id: tenant, name: tenant, status: "active", createdAt: T, updatedAt: T });
      const calls = await Promise.all(
        Array.from({ length: 16 }, async (_, i) => {
          const start = performance.now();
          const conveyor = new Conveyor({ store: stores[i % 8]!, tenant, clock: new ManualClock(T), config: { breakerMaxQueues: 5 } });
          const outcome = await conveyor.setBreaker(`q${i}`, {}).then(
            () => "ok" as const,
            (err: unknown) => (err instanceof ConflictError ? ("conflict" as const) : err),
          );
          return { outcome, start, end: performance.now() };
        }),
      );
      const latestStart = Math.max(...calls.map((c) => c.start));
      if (calls.every((c) => c.end > latestStart)) overlapped++;
      const count = Number((await admin.query<{ n: number }>(`SELECT count(*) AS n FROM "${schema}".queues WHERE tenant_id = $1 AND breaker_failure_rate IS NOT NULL`, [tenant])).rows[0]!.n);
      expect({ round, ok: calls.filter((c) => c.outcome === "ok").length, conflict: calls.filter((c) => c.outcome === "conflict").length, count }).toEqual({ round, ok: 5, conflict: 11, count: 5 });
    }
    console.log(`[breaker limit] ${ROUNDS} rounds, overlapped ${overlapped}/${ROUNDS}`);
    expect(overlapped).toBeGreaterThanOrEqual(Math.ceil(ROUNDS / 5));
  }, 120_000);
});
