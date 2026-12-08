// Where webhooks may be delivered, checked when one is registered and again at every delivery, on
// the address actually connected to. Real HTTP servers on 127.0.0.1 stand in for internal services;
// a stub resolver stands in for DNS (including DNS that changes its answer: rebinding).
import { createServer, type IncomingMessage, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import type { ConveyorConfig } from "../../src/core/config.js";
import type { Conveyor } from "../../src/core/conveyor.js";
import type { Job } from "../../src/core/types.js";
import { WebhookDispatcher, type FetchLike } from "../../src/webhooks/dispatcher.js";
import { SIGNATURE_HEADER, verify } from "../../src/webhooks/signing.js";
import type { Resolver } from "../../src/webhooks/transport.js";
import { manualClock, setup } from "../helpers.js";
import { startApi, type Api } from "./api-harness.js";

const SECRET = "whsec_test_secret_0123456789abcdef";

interface Received {
  method: string;
  url: string;
  host: string;
  headers: IncomingMessage["headers"];
  body: string;
}

const servers: Server[] = [];
let api: Api | undefined;

afterEach(async () => {
  await api?.close();
  api = undefined;
  for (const s of servers.splice(0)) {
    s.closeAllConnections();
    await new Promise((r) => s.close(r));
  }
});

/** An HTTP server on 127.0.0.1 that records what it receives and answers with `respond`. */
async function server(respond: (req: IncomingMessage, res: import("node:http").ServerResponse) => void = (_q, r) => r.end("ok")) {
  const received: Received[] = [];
  const s = createServer((req, res) => {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      received.push({ method: req.method!, url: req.url!, host: req.headers.host!, headers: req.headers, body });
      respond(req, res);
    });
  });
  await new Promise<void>((r) => s.listen(0, "127.0.0.1", () => r()));
  servers.push(s);
  return { received, port: (s.address() as AddressInfo).port, server: s };
}

/** A resolver that answers from a table, counting lookups. */
function resolver(table: Record<string, string | string[] | ((n: number) => string)>) {
  const calls: string[] = [];
  const resolve: Resolver = async (host) => {
    calls.push(host);
    const entry = table[host];
    if (entry === undefined) throw Object.assign(new Error(`getaddrinfo ENOTFOUND ${host}`), { code: "ENOTFOUND" });
    const answer = typeof entry === "function" ? entry(calls.filter((h) => h === host).length) : entry;
    return (Array.isArray(answer) ? answer : [answer]).map((address) => ({ address, family: address.includes(":") ? 6 : 4 }));
  };
  return { resolve, calls };
}

async function dispatcher(config: Partial<ConveyorConfig>, opts: { resolve?: Resolver; fetchImpl?: FetchLike } = {}) {
  const clock = manualClock();
  const s = await setup({ clock, config });
  const d = new WebhookDispatcher(s.conveyor, opts.fetchImpl, { resolve: opts.resolve });
  const job = (await s.conveyor.enqueue({ queue: "q", name: "send" })) as Job;
  return { ...s, clock, d, job };
}

/** Make an event (a job enqueued) and deliver it: sequence, fan out to the webhooks, one delivery pass. */
async function deliver(d: WebhookDispatcher, conveyor: Conveyor): Promise<void> {
  await conveyor.enqueue({ queue: "q", name: "x" });
  await conveyor.system.sequenceEvents(1000);
  await d.fanOut();
  await d.deliverDue();
}

describe("registration (POST /v1/webhooks)", () => {
  const strict = { webhookAllowPrivate: false };

  it.each([
    ["loopback", "http://127.0.0.1:6379/"],
    ["loopback, decimal", "http://2130706433/"],
    ["loopback, hex", "http://0x7f000001/"],
    ["loopback, octal", "http://0177.0.0.1/"],
    ["loopback, IPv6", "http://[::1]/"],
    ["loopback, IPv4-mapped IPv6", "http://[::ffff:127.0.0.1]/"],
    ["loopback, IPv4-mapped IPv6 in hex", "http://[::ffff:7f00:1]/"],
    ["private", "http://10.0.0.1/"],
    ["private", "https://192.168.1.10/"],
    ["link-local", "http://169.254.1.1/"],
    ["metadata", "http://169.254.169.254/latest/meta-data/"],
    ["metadata, IPv6", "http://[fd00:ec2::254]/"],
    ["CGNAT", "http://100.64.0.1/"],
    ["unique-local", "http://[fd12:3456::1]/"],
    ["multicast", "http://224.0.0.251/"],
    ["unspecified", "http://0.0.0.0:7420/"],
    ["unspecified, IPv6", "http://[::]/"],
  ])("refuses a %s address (%s)", async (_kind, url) => {
    api = await startApi({ config: strict });
    const res = await api.req("POST", "/v1/webhooks", { body: { url, events: ["*"] } });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toMatch(/is not allowed \((loopback|private|link-local|metadata|cgnat|unique-local|multicast|unspecified)\)/);
    expect(await api.webhooks.list()).toEqual([]);
  });

  it("refuses a URL with a user name and password, even where private addresses are allowed", async () => {
    api = await startApi({ config: { webhookAllowPrivate: true } });
    for (const url of ["https://user:pass@hooks.example.test/x", "https://user@hooks.example.test/x"]) {
      const res = await api.req("POST", "/v1/webhooks", { body: { url, events: ["*"] } });
      expect(res.status).toBe(400);
      expect(res.body.error.message).toBe("url must not contain a user name or password");
    }
  });

  it("refuses a host name that resolves to a forbidden address (any of its addresses), or doesn't resolve", async () => {
    const { resolve } = resolver({ "internal.test": "10.0.0.5", "mixed.test": ["93.184.216.34", "127.0.0.1"], "public.test": "93.184.216.34" });
    api = await startApi({ config: strict, resolve });
    const internal = await api.req("POST", "/v1/webhooks", { body: { url: "https://internal.test/h", events: ["*"] } });
    expect(internal.status).toBe(400);
    expect(internal.body.error.message).toBe("internal.test resolves to 10.0.0.5, which is not allowed (private)");
    expect((await api.req("POST", "/v1/webhooks", { body: { url: "https://mixed.test/h", events: ["*"] } })).status).toBe(400);
    const missing = await api.req("POST", "/v1/webhooks", { body: { url: "https://nowhere.test/h", events: ["*"] } });
    expect(missing.status).toBe(400);
    expect(missing.body.error.message).toBe("could not resolve nowhere.test: ENOTFOUND");
    expect((await api.req("POST", "/v1/webhooks", { body: { url: "https://public.test/h", events: ["*"] } })).status).toBe(201);
  });

  it("refuses http:// when CONVEYOR_WEBHOOK_REQUIRE_HTTPS is set, and allows it otherwise", async () => {
    const { resolve } = resolver({ "public.test": "93.184.216.34" });
    api = await startApi({ config: { ...strict, webhookRequireHttps: true }, resolve });
    const res = await api.req("POST", "/v1/webhooks", { body: { url: "http://public.test/h", events: ["*"] } });
    expect(res.status).toBe(400);
    expect(res.body.error.message).toBe("url must be https (CONVEYOR_WEBHOOK_REQUIRE_HTTPS is set)");
    await api.close();
    api = await startApi({ config: strict, resolve });
    expect((await api.req("POST", "/v1/webhooks", { body: { url: "http://public.test/h", events: ["*"] } })).status).toBe(201);
  });

  it("allows internal addresses with CONVEYOR_WEBHOOK_ALLOW_PRIVATE (development and tests)", async () => {
    api = await startApi({ config: { webhookAllowPrivate: true } });
    expect((await api.req("POST", "/v1/webhooks", { body: { url: "http://127.0.0.1:9000/h", events: ["*"] } })).status).toBe(201);
  });
});

describe("delivery", () => {
  it("checks the address it connects to: a name that rebinds to 127.0.0.1 after registration is refused", async () => {
    const target = await server();
    // Public when the webhook is registered, loopback from then on.
    const { resolve, calls } = resolver({ "rebind.test": (n) => (n === 1 ? "93.184.216.34" : "127.0.0.1") });
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: false }, { resolve });
    const hook = await d.create({ url: `http://rebind.test:${target.port}/hook`, events: ["*"], secret: SECRET });
    await deliver(d, conveyor);
    expect(calls).toEqual(["rebind.test", "rebind.test"]); // registration, then the connection
    expect(target.received).toEqual([]);
    const [delivery] = await d.deliveries(hook.id);
    expect(delivery).toMatchObject({ status: "pending", attempts: 1, lastStatusCode: null });
    expect(delivery!.lastError).toBe(`refused: rebind.test resolves to 127.0.0.1, which is not allowed (loopback)`);
  });

  it("connects to the address the check approved (the lookup hook's answer), sending the URL's host name", async () => {
    const target = await server();
    const { resolve } = resolver({ "hooks.test": "127.0.0.1" });
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: true }, { resolve });
    const hook = await d.create({ url: `http://hooks.test:${target.port}/in`, events: ["*"], secret: SECRET });
    await deliver(d, conveyor);
    expect(target.received).toHaveLength(1);
    expect(target.received[0]).toMatchObject({ method: "POST", url: "/in", host: `hooks.test:${target.port}` });
    expect((await d.deliveries(hook.id))[0]).toMatchObject({ status: "succeeded", lastStatusCode: 200 });
  });

  it("refuses, at delivery, a stored webhook that points at a forbidden literal address (registered before the checks)", async () => {
    const target = await server();
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: false });
    await conveyor.store.insertWebhook({ id: "old", url: `http://127.0.0.1:${target.port}/`, secret: SECRET, events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: true, createdAt: 0, previousSecret: null, previousSecretExpiresAt: null });
    await deliver(d, conveyor);
    expect(target.received).toEqual([]);
    expect((await d.deliveries("old"))[0]).toMatchObject({ status: "pending", lastError: "refused: address 127.0.0.1 is not allowed (loopback)" });
  });

  it("does not follow redirects: a 3xx is a failed attempt, and the redirect target gets nothing", async () => {
    const internal = await server();
    const redirector = await server((_q, r) => {
      r.writeHead(307, { location: `http://127.0.0.1:${internal.port}/admin/flush` });
      r.end();
    });
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: true, webhookMaxAttempts: 3 });
    const hook = await d.create({ url: `http://127.0.0.1:${redirector.port}/hook`, events: ["*"], secret: SECRET });
    await deliver(d, conveyor);
    expect(redirector.received).toHaveLength(1);
    expect(internal.received).toEqual([]);
    expect((await d.deliveries(hook.id))[0]).toMatchObject({ status: "pending", lastStatusCode: 307, lastError: "HTTP 307: redirects are not followed" });
  });

  it("asks a replacement transport not to follow redirects either (redirect: manual)", async () => {
    const internal = await server();
    const redirector = await server((_q, r) => {
      r.writeHead(302, { location: `http://127.0.0.1:${internal.port}/` });
      r.end();
    });
    // The platform fetch, which follows redirects unless told not to.
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: true }, { fetchImpl: (url, init) => fetch(url, init) });
    const hook = await d.create({ url: `http://127.0.0.1:${redirector.port}/`, events: ["*"], secret: SECRET });
    await deliver(d, conveyor);
    expect(internal.received).toEqual([]);
    expect((await d.deliveries(hook.id))[0]).toMatchObject({ lastStatusCode: 302, lastError: "HTTP 302: redirects are not followed" });
  });

  it("cancels the response body instead of leaving it (and its connection) open", async () => {
    let cancelled = false;
    const body = new ReadableStream({
      pull: (c) => c.enqueue(new Uint8Array(1024)),
      cancel: () => {
        cancelled = true;
      },
    });
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: true }, { fetchImpl: async () => new Response(body, { status: 200 }) });
    await d.create({ url: "http://127.0.0.1:1/", events: ["*"], secret: SECRET });
    await deliver(d, conveyor);
    expect(cancelled).toBe(true);
  });

  it("never reads a response body: an endless one doesn't hold the delivery or the connection", async () => {
    let closed!: () => void;
    const connectionClosed = new Promise<void>((r) => (closed = r));
    const endless = await server((_q, res) => {
      res.writeHead(200, { "content-type": "application/octet-stream" });
      const t = setInterval(() => res.write(Buffer.alloc(64 * 1024)), 5);
      res.on("close", () => {
        clearInterval(t);
        closed();
      });
    });
    const { d, conveyor } = await dispatcher({ webhookAllowPrivate: true });
    const hook = await d.create({ url: `http://127.0.0.1:${endless.port}/`, events: ["*"], secret: SECRET });
    await deliver(d, conveyor);
    expect((await d.deliveries(hook.id))[0]).toMatchObject({ status: "succeeded", lastStatusCode: 200 });
    await connectionClosed; // the test times out if the socket is kept
  });
});

describe("secret rotation", () => {
  it("signs with both secrets during the grace period, then with the new one only", async () => {
    const target = await server();
    api = await startApi({ config: { webhookAllowPrivate: true }, realTransport: true });
    const created = await api.req("POST", "/v1/webhooks", { body: { url: `http://127.0.0.1:${target.port}/`, events: ["*"], secret: SECRET } });
    const rotated = await api.req("POST", `/v1/webhooks/${created.body.id}/rotate-secret`, { body: { graceSeconds: 3600 } });
    expect(rotated.status).toBe(200);
    const newSecret = rotated.body.secret as string;
    expect(newSecret).toMatch(/^whsec_/);
    expect(newSecret).not.toBe(SECRET);
    expect(rotated.body.previousSecretExpiresAt).toBe(new Date(api.clock.now() + 3_600_000).toISOString());
    expect(JSON.stringify((await api.req("GET", "/v1/webhooks")).body)).not.toContain(SECRET);

    const nowSec = () => Math.floor(api!.clock.now() / 1000);
    await deliver(api.webhooks, api.conveyor);
    const during = target.received.at(-1)!;
    const header = during.headers[SIGNATURE_HEADER] as string;
    expect(header.match(/v1=/g)).toHaveLength(2);
    expect(verify(newSecret, during.body, header, nowSec())).toBe(true);
    expect(verify(SECRET, during.body, header, nowSec())).toBe(true);

    api.clock.advance(3_600_000);
    await deliver(api.webhooks, api.conveyor);
    const after = target.received.at(-1)!;
    const afterHeader = after.headers[SIGNATURE_HEADER] as string;
    expect(afterHeader.match(/v1=/g)).toHaveLength(1);
    expect(verify(newSecret, after.body, afterHeader, nowSec())).toBe(true);
    expect(verify(SECRET, after.body, afterHeader, nowSec())).toBe(false);
  });

  it("drops the old secret at once with graceSeconds 0, and takes a given secret of 32 bytes or more", async () => {
    api = await startApi({ config: { webhookAllowPrivate: true } });
    const created = await api.req("POST", "/v1/webhooks", { body: { url: "http://127.0.0.1:9/", events: ["*"] } });
    const given = "whsec_given_secret_0123456789abcdef";
    const rotated = await api.req("POST", `/v1/webhooks/${created.body.id}/rotate-secret`, { body: { secret: given, graceSeconds: 0 } });
    expect(rotated.body).toMatchObject({ secret: given, previousSecretExpiresAt: null });
    expect(await api.store.getWebhook(created.body.id)).toMatchObject({ secret: given, previousSecret: null });
    const short = await api.req("POST", `/v1/webhooks/${created.body.id}/rotate-secret`, { body: { secret: "too-short" } });
    expect(short.status).toBe(400);
    expect(short.body.error.message).toBe("secret must be at least 32 bytes, got 9");
    expect((await api.req("POST", `/v1/webhooks/${created.body.id}/rotate-secret`, { body: { graceSeconds: 31 * 86400 } })).status).toBe(400);
    expect((await api.req("POST", "/v1/webhooks/nope/rotate-secret", { body: {} })).status).toBe(404);
  });
});
