// Tenant isolation across real processes, on a PostgreSQL server (CONVEYOR_TEST_DATABASE_URL):
// one `conveyor serve`, an HTTP worker per tenant (acme, bravo; each with its tenant's token), and
// a `conveyor worker --tenant bravo`, all on one database with a third tenant (charlie) that gets
// suspended. Both tenants use the same queue name. Jobs and webhooks go through both tenants at
// once; then nothing of one tenant may show up in the other: jobs, results, history, webhook
// deliveries, audit entries. A suspended tenant's token gets 403 on every route, and one tenant
// hitting its quota doesn't slow the other.
//
// (Every process records its events in the event log, so the jobs the CLI worker completes send
// their webhooks too: serve's dispatcher delivers them from the log, each to its own tenant's
// webhooks only.)
import { spawn, type ChildProcess } from "node:child_process";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createSystemToken, createToken } from "../../src/api/auth.js";
import { tenantId } from "../../src/core/tenant.js";
import { connectPostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { verify } from "../../src/webhooks/signing.js";
import { testSchema } from "../pg-schemas.js";
import { setup } from "../helpers.js";
import { ApiServer } from "../../src/api/server.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { TEST_DATABASE_URL } from "../store-specs.js";

const ROOT = fileURLToPath(new URL("../..", import.meta.url));
const CLI = fileURLToPath(new URL("../../src/cli/index.ts", import.meta.url));
const HTTP_WORKER = fileURLToPath(new URL("../fixtures/tenant-http-worker.mjs", import.meta.url));
const HANDLERS = fileURLToPath(new URL("../fixtures/tenant-handlers.mjs", import.meta.url));
const JOBS_PER_TENANT = 40;
const SECRETS = { acme: "whsec_acme_0123456789abcdef0123456789abcdef", bravo: "whsec_bravo_0123456789abcdef0123456789abcdef" };

type Res = { status: number; body: any; ms: number; start: number; end: number };

describe.runIf(TEST_DATABASE_URL)("tenant isolation across processes: serve, HTTP workers and a CLI worker on one PostgreSQL database", () => {
  const schema = testSchema("mp");
  const env = { ...process.env, CONVEYOR_DATABASE_URL: TEST_DATABASE_URL!, CONVEYOR_DATABASE_SCHEMA: schema, CONVEYOR_LOG_LEVEL: "info", CONVEYOR_DB: "" };
  const children: ChildProcess[] = [];
  const tokens: Record<string, string> = {};
  const tokenIds: Record<string, string[]> = { acme: [], bravo: [], charlie: [] };
  const deliveries: { tenant: string; headers: Record<string, string | string[] | undefined>; body: string }[] = [];
  let receiver: Server;
  let receiverUrl = "";
  let base = "";
  let serveErr = "";

  function spawnNode(args: string[], extraEnv: Record<string, string>, label: string) {
    const child = spawn(process.execPath, args, { cwd: ROOT, env: { ...env, ...extraEnv }, stdio: ["ignore", "pipe", "pipe"] });
    children.push(child);
    let out = "";
    let err = "";
    child.stdout!.on("data", (c) => (out += c));
    child.stderr!.on("data", (c) => (err += c));
    return { child, out: () => out, err: () => err, label };
  }

  async function api(method: string, path: string, token: string, body?: unknown): Promise<Res> {
    const start = performance.now();
    const res = await fetch(base + path, {
      method,
      headers: { authorization: `Bearer ${token}`, ...(body === undefined ? {} : { "content-type": "application/json" }) },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    const end = performance.now();
    return { status: res.status, body: text ? JSON.parse(text) : undefined, ms: end - start, start, end };
  }

  async function until<T>(what: string, fn: () => Promise<T | undefined | false>, timeoutMs = 60_000): Promise<T> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const v = await fn();
      if (v) return v;
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}; serve stderr:\n${serveErr.slice(-3000)}`);
      await new Promise((r) => setTimeout(r, 100));
    }
  }

  beforeAll(async () => {
    // The database: three tenants, their tokens, a system token.
    const store = await connectPostgresStore(TEST_DATABASE_URL!, { schema });
    await store.migrate();
    for (const t of ["acme", "bravo", "charlie"]) {
      const id = tenantId(t);
      await store.insertTenant({ id, name: t, status: "active", createdAt: Date.now(), updatedAt: Date.now() });
      for (const [name, scopes] of [
        ["admin", ["admin"]],
        ["worker", ["workers"]],
      ] as const) {
        const made = await createToken(store.forTenant(id), name, [...scopes], Date.now());
        tokens[`${t}-${name}`] = made.secret;
        tokenIds[t]!.push(made.token.id);
      }
    }
    tokens.ops = (await createSystemToken(store, "ops", Date.now())).secret;
    await store.close();
    // A webhook receiver, one path per tenant.
    receiver = createServer((req, res) => {
      let body = "";
      req.on("data", (c) => (body += c));
      req.on("end", () => {
        deliveries.push({ tenant: req.url!.slice(1), headers: req.headers, body });
        res.end("ok");
      });
    });
    await new Promise<void>((r) => receiver.listen(0, "127.0.0.1", r));
    receiverUrl = `http://127.0.0.1:${(receiver.address() as AddressInfo).port}`;
    // serve, then the workers.
    const serve = spawnNode(["--import", "tsx", CLI, "serve", "--port", "0"], { CONVEYOR_WEBHOOK_ALLOW_PRIVATE: "true", CONVEYOR_HOST: "127.0.0.1" }, "serve");
    const listening = await until("serve to listen", async () => {
      serveErr = serve.err();
      const line = serveErr.split("\n").find((l) => l.includes('"conveyor listening"'));
      return line ? (JSON.parse(line) as { url: string }) : undefined;
    });
    base = listening.url;
    for (const t of ["acme", "bravo"]) {
      const w = spawnNode([HTTP_WORKER], { CONVEYOR_URL: base, CONVEYOR_TOKEN: tokens[`${t}-worker`]!, WORKER_LABEL: `http-${t}`, CONVEYOR_QUEUES: "emails" }, `http-${t}`);
      await until(`http worker ${t}`, async () => w.out().includes("ready"));
    }
    const cliWorker = spawnNode(["--import", "tsx", CLI, "worker", "--handlers", HANDLERS, "--queues", "emails", "--tenant", "bravo", "--concurrency", "4"], { WORKER_LABEL: "cli-bravo" }, "cli-bravo");
    await until("cli worker", async () => cliWorker.err().includes("database ready"));
  }, 120_000);

  afterAll(async () => {
    for (const c of children) c.kill("SIGTERM");
    await Promise.all(children.map((c) => (c.exitCode === null ? new Promise((r) => c.once("exit", r)) : undefined)));
    receiver?.close();
    const store = await connectPostgresStore(TEST_DATABASE_URL!, { schema });
    await store.db.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await store.close();
  });

  it("jobs, results, history, webhook deliveries and audit entries never cross a tenant", async () => {
    for (const t of ["acme", "bravo"] as const) {
      const hook = await api("POST", "/v1/webhooks", tokens[`${t}-admin`]!, { url: `${receiverUrl}/${t}`, events: ["job.enqueued", "job.completed"], secret: SECRETS[t] });
      expect(hook.status).toBe(201);
    }
    // Both tenants at once, on the same queue name.
    const made = await Promise.all(
      Array.from({ length: JOBS_PER_TENANT }, (_, i) => i).flatMap((i) => [
        api("POST", "/v1/jobs", tokens["acme-admin"]!, { queue: "emails", name: "work", payload: { tenant: "acme", i } }),
        api("POST", "/v1/jobs", tokens["bravo-admin"]!, { queue: "emails", name: "work", payload: { tenant: "bravo", i } }),
      ]),
    );
    expect(made.every((r) => r.status === 201)).toBe(true);
    const ids = { acme: made.filter((_, i) => i % 2 === 0).map((r) => r.body.id as string), bravo: made.filter((_, i) => i % 2 === 1).map((r) => r.body.id as string) };
    const list = async (t: "acme" | "bravo") =>
      (await api("GET", "/v1/jobs?limit=500", tokens[`${t}-admin`]!)).body.items as { id: string; state: string; result: any; createdAt: string; finishedAt: string }[];
    for (const t of ["acme", "bravo"] as const) await until(`${t}'s jobs to complete`, async () => (await list(t)).filter((j) => j.state === "completed").length === JOBS_PER_TENANT);

    // Overlap: acme's jobs whose life (enqueued to finished) overlapped one of bravo's: both tenants'
    // jobs were in the system, and being worked on, at the same time.
    const spans = async (t: "acme" | "bravo") => (await list(t)).map((j) => [Date.parse(j.createdAt), Date.parse(j.finishedAt)] as const);
    const [sa, sb] = [await spans("acme"), await spans("bravo")];
    const concurrent = sa.filter(([s1, e1]) => sb.some(([s2, e2]) => s1 <= e2 && s2 <= e1)).length;
    expect(concurrent).toBeGreaterThan(0);
    // Jobs: each tenant lists exactly its own, and each was run by one of its own workers.
    const workers: Record<string, Record<string, number>> = {};
    for (const t of ["acme", "bravo"] as const) {
      const jobs = await list(t);
      expect(jobs.map((j) => j.id).sort()).toEqual([...ids[t]].sort());
      workers[t] = {};
      for (const j of jobs) workers[t]![j.result.worker] = (workers[t]![j.result.worker] ?? 0) + 1;
      for (const j of jobs) if (j.result.sawTenant !== undefined) expect(j.result.sawTenant).toBe(t);
    }
    expect(Object.keys(workers.acme!)).toEqual(["http-acme"]);
    expect(Object.keys(workers.bravo!).every((w) => ["http-bravo", "cli-bravo"].includes(w))).toBe(true);
    // History: another tenant's job is not found; a job's claim names its own tenant's worker.
    for (const t of ["acme", "bravo"] as const) {
      const other = t === "acme" ? "bravo" : "acme";
      for (const id of ids[t].slice(0, 10)) {
        expect((await api("GET", `/v1/jobs/${id}/events`, tokens[`${other}-admin`]!)).status).toBe(404);
        const events = (await api("GET", `/v1/jobs/${id}/events`, tokens[`${t}-admin`]!)).body.items as { type: string; data: any }[];
        const claimedBy = events.find((e) => e.type === "claimed")!.data.workerId as string;
        expect(claimedBy.startsWith(t === "acme" ? "http-acme" : "http-bravo") || (t === "bravo" && !claimedBy.startsWith("http-"))).toBe(true);
      }
    }
    // Webhooks: every delivery is of its own tenant's jobs, signed with its own tenant's secret only.
    await until("webhook deliveries", async () => deliveries.filter((d) => d.tenant === "acme").length >= 2 * JOBS_PER_TENANT && deliveries.filter((d) => d.tenant === "bravo").length >= JOBS_PER_TENANT);
    for (const d of deliveries) {
      const t = d.tenant as "acme" | "bravo";
      const other = t === "acme" ? "bravo" : "acme";
      const body = JSON.parse(d.body) as { event: string; data: { id: string } };
      expect(ids[t], `${t} delivery of ${body.data.id}`).toContain(body.data.id);
      expect(verify(SECRETS[t], d.body, d.headers["conveyor-signature"] as string)).toBe(true);
      expect(verify(SECRETS[other], d.body, d.headers["conveyor-signature"] as string)).toBe(false);
    }
    // Audit: each tenant's log has its own entries only, made with its own tokens.
    for (const t of ["acme", "bravo"] as const) {
      const entries = (await api("GET", "/v1/audit?limit=500", tokens[`${t}-admin`]!)).body.items as { tenantId: string; actor: { tokenId: string | null } }[];
      expect(entries.length).toBeGreaterThan(0);
      for (const e of entries) {
        expect(e.tenantId).toBe(t);
        if (e.actor.tokenId) expect(tokenIds[t]).toContain(e.actor.tokenId);
      }
    }
    const all = (await api("GET", "/v1/audit?limit=500", tokens.ops!)).body.items as { tenantId: string; actor: { kind: string; tokenId: string | null } }[];
    for (const e of all.filter((x) => x.actor.kind === "tenant" && x.actor.tokenId)) expect(tokenIds[e.tenantId]).toContain(e.actor.tokenId);
    console.log(
      `[multi-process] ${JOBS_PER_TENANT} jobs per tenant; ${concurrent} of acme's were in flight (enqueued to finished) together with one of bravo's; run by ${JSON.stringify(workers)}; deliveries acme ${deliveries.filter((d) => d.tenant === "acme").length}, bravo ${deliveries.filter((d) => d.tenant === "bravo").length}`,
    );
  }, 180_000);

  it("a suspended tenant's token gets 403 on every route; the others carry on", async () => {
    expect((await api("PATCH", "/v1/tenants/charlie", tokens.ops!, { status: "suspended" })).status).toBe(200);
    // The route table, from a server of the same build.
    const s = await setup();
    const routes = new ApiServer({ conveyor: s.conveyor, broker: s.broker, scheduler: new Scheduler(s.conveyor), webhooks: new WebhookDispatcher(s.conveyor), metrics: undefined }).router.routes;
    await s.store.close();
    const refused: string[] = [];
    for (const route of routes.filter((r) => r.scope !== undefined)) {
      for (const token of [tokens["charlie-admin"]!, tokens["charlie-worker"]!]) {
        const res = await api(route.method, route.pattern.replace(/:\w+/g, "x"), token, ["POST", "PUT", "PATCH"].includes(route.method) ? {} : undefined);
        expect({ route: `${route.method} ${route.pattern}`, status: res.status, code: res.body?.error?.code }).toEqual({ route: `${route.method} ${route.pattern}`, status: 403, code: "tenant_unavailable" });
      }
      refused.push(`${route.method} ${route.pattern}`);
    }
    expect(refused.length).toBeGreaterThan(40);
    expect((await api("GET", "/v1/jobs", tokens["acme-admin"]!)).status).toBe(200);
    console.log(`[multi-process] charlie suspended: 403 tenant_unavailable on all ${refused.length} authenticated routes, for its admin and worker tokens`);
  }, 60_000);

  it("one tenant hitting its quota doesn't slow or block the other", async () => {
    // acme: its queue paused (jobs pile up), a job quota of 5.
    expect((await api("POST", "/v1/queues/emails/pause", tokens["acme-admin"]!)).status).toBe(200);
    expect((await api("PATCH", "/v1/tenants/acme", tokens.ops!, { quotas: { maxUnfinishedJobs: 5 } })).status).toBe(200);
    const bravo = () => api("POST", "/v1/jobs", tokens["bravo-admin"]!, { queue: "emails", name: "work" });
    // Baseline: bravo alone.
    const baseline: Res[] = [];
    for (let i = 0; i < 40; i++) baseline.push(await bravo());
    // Then bravo again, while acme hammers its quota from 8 concurrent clients.
    let hammering = true;
    const acme: Res[] = [];
    const hammer = Promise.all(
      Array.from({ length: 8 }, async () => {
        while (hammering) acme.push(await api("POST", "/v1/jobs", tokens["acme-admin"]!, { queue: "emails", name: "work" }));
      }),
    );
    await new Promise((r) => setTimeout(r, 100));
    const during: Res[] = [];
    for (let i = 0; i < 40; i++) during.push(await bravo());
    hammering = false;
    await hammer;
    const p = (xs: Res[], q: number) => xs.map((x) => x.ms).sort((a, b) => a - b)[Math.floor((xs.length - 1) * q)]!;
    const windowStart = Math.min(...acme.map((r) => r.start));
    const windowEnd = Math.max(...acme.map((r) => r.end));
    const overlapped = during.filter((r) => r.start < windowEnd && r.end > windowStart).length;
    const refusals = acme.filter((r) => r.status === 429);
    console.log(
      `[multi-process] quota: acme sent ${acme.length} enqueues (${acme.filter((r) => r.status === 201).length} accepted, ${refusals.length} refused 429) while bravo sent ${during.length}, ${overlapped} of them during acme's burst; bravo p50/p95 ms alone ${p(baseline, 0.5).toFixed(1)}/${p(baseline, 0.95).toFixed(1)}, during ${p(during, 0.5).toFixed(1)}/${p(during, 0.95).toFixed(1)}`,
    );
    expect(acme.filter((r) => r.status === 201).length).toBeLessThanOrEqual(5);
    expect(refusals.length).toBeGreaterThan(20);
    expect(refusals[0]!.body.error).toMatchObject({ code: "quota_exceeded", quota: "maxUnfinishedJobs", limit: 5 });
    expect(during.every((r) => r.status === 201)).toBe(true);
    expect(overlapped).toBe(during.length);
    // Not blocked, and not noticeably slowed: a generous bound (the machine is shared), well below
    // what waiting on acme's lock would add.
    expect(p(during, 0.5)).toBeLessThan(p(baseline, 0.5) * 4 + 50);
  }, 120_000);
});
