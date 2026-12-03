// The HTTP server's own defences: what a browser on another site can make it do (CSRF, DNS
// rebinding), request targets that a proxy and the router could read differently, request ids,
// and the limits that keep slow or numerous clients from holding the server. Real sockets,
// because these are about what arrives on the wire.
import { request } from "node:http";
import { connect, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import type { ConveyorConfig } from "../../src/core/config.js";
import { startApi, type Api } from "./api-harness.js";

let api: Api | undefined;
const sockets: Socket[] = [];

afterEach(async () => {
  for (const s of sockets.splice(0)) s.destroy();
  await api?.close();
  api = undefined;
});

const port = (a: Api) => Number(new URL(a.base).port);

/** One request exactly as given (path and headers are not normalised), with no connection reuse. */
function send(a: Api, method: string, path: string, headers: Record<string, string> = {}, body?: string): Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: any }> {
  return new Promise((resolve, reject) => {
    const req = request({ host: "127.0.0.1", port: port(a), method, path, headers: { connection: "close", ...headers }, agent: false, setHost: !("host" in headers) }, (res) => {
      let data = "";
      res.on("data", (c) => (data += c));
      res.on("end", () => {
        let parsed: unknown = data;
        try {
          parsed = data ? JSON.parse(data) : undefined;
        } catch {
          // not JSON
        }
        resolve({ status: res.statusCode!, headers: res.headers, body: parsed });
      });
    });
    req.on("error", reject);
    req.end(body);
  });
}

async function start(config: Partial<ConveyorConfig> = {}, tokens?: Record<string, ("admin" | "jobs:read")[]>) {
  api = await startApi({ config, tokens });
  return api;
}

describe("content types (CSRF with HTML forms and simple requests)", () => {
  // A cross-site form or a "simple" fetch can send a POST with these types and no body. Before,
  // an empty body was accepted whatever its type, so such a request paused the queue.
  it.each(["text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"])("refuses a bodiless POST with content-type %s (415)", async (type) => {
    const a = await start();
    const res = await send(a, "POST", "/v1/queues/q/pause", { "content-type": type });
    expect(res.status).toBe(415);
    expect(res.body).toEqual({ error: { code: "bad_request", message: "content-type must be application/json" } });
    expect((await a.conveyor.queueSettings("q")).paused).toBe(false);
  });

  it("refuses a body of another type (415), as before", async () => {
    const a = await start();
    expect((await send(a, "POST", "/v1/jobs", { "content-type": "text/plain" }, JSON.stringify({ queue: "q", name: "x" }))).status).toBe(415);
    expect((await send(a, "PUT", "/v1/queues/q", { "content-type": "text/plain" }, "{}")).status).toBe(415);
  });

  it("accepts JSON (with parameters), and a POST with neither body nor type (curl -X POST)", async () => {
    const a = await start();
    expect((await send(a, "POST", "/v1/jobs", { "content-type": "Application/JSON; charset=utf-8" }, JSON.stringify({ queue: "q", name: "x" }))).status).toBe(201);
    expect((await send(a, "POST", "/v1/queues/q/pause")).status).toBe(200);
  });
});

describe("Origin (CSRF)", () => {
  it("refuses a request a browser sends from another site (403), changing nothing", async () => {
    const a = await start();
    const res = await send(a, "POST", "/v1/queues/q/pause", { origin: "https://evil.example" });
    expect(res.status).toBe(403);
    expect(res.body).toEqual({ error: { code: "forbidden", message: "cross-origin requests are not allowed" } });
    expect((await send(a, "POST", "/v1/queues/q/pause", { origin: "null" })).status).toBe(403);
    expect((await a.conveyor.queueSettings("q")).paused).toBe(false);
  });

  it("accepts the server's own origin", async () => {
    const a = await start();
    expect((await send(a, "POST", "/v1/queues/q/pause", { origin: `http://127.0.0.1:${port(a)}` })).status).toBe(200);
  });
});

describe("Host allowlist (DNS rebinding)", () => {
  it("refuses a Host that isn't this server's (421)", async () => {
    const a = await start();
    const res = await send(a, "GET", "/v1/jobs", { host: `attacker.example:${port(a)}` });
    expect(res.status).toBe(421);
    expect(res.body.error).toEqual({ code: "misdirected_request", message: `host "attacker.example:${port(a)}" is not served here; add it to CONVEYOR_ALLOWED_HOSTS if it should be` });
  });

  it.each(["localhost", "127.0.0.1", "[::1]", "LOCALHOST."])("accepts the loopback name %s, with any port", async (host) => {
    const a = await start();
    expect((await send(a, "GET", "/v1/jobs", { host: `${host}:1234` })).status).toBe(200);
    expect((await send(a, "GET", "/v1/jobs", { host })).status).toBe(200);
  });

  it("refuses a malformed Host", async () => {
    const a = await start();
    for (const host of ["127.0.0.1@attacker.example", "attacker.example/x", "a b"]) {
      expect((await send(a, "GET", "/v1/jobs", { host })).status, host).toBe(421);
    }
  });

  it("answers /health whatever the Host (load balancers and probes use the IP)", async () => {
    const a = await start();
    expect((await send(a, "GET", "/health", { host: "10.1.2.3:7420" })).status).toBe(200);
  });

  it("takes the names in CONVEYOR_ALLOWED_HOSTS instead, or any host with *", async () => {
    const a = await start({ allowedHosts: ["queue.internal"] }, { admin: ["admin"] });
    const auth = { authorization: `Bearer ${a.secrets.admin}` };
    expect((await send(a, "GET", "/v1/jobs", { ...auth, host: "queue.internal:7420" })).status).toBe(200);
    expect((await send(a, "GET", "/v1/jobs", { ...auth, host: "localhost" })).status).toBe(421);
    await a.close();
    const any = await start({ allowedHosts: ["*"] }, { admin: ["admin"] });
    expect((await send(any, "GET", "/v1/jobs", { authorization: `Bearer ${any.secrets.admin}`, host: "whatever.example" })).status).toBe(200);
  });
});

describe("request targets", () => {
  // A URL parser reads "//x/v1/tokens" as host "x" and path "/v1/tokens": the router used to
  // serve /v1/tokens for it, past any proxy rule written for "/v1/tokens".
  it.each(["//x/v1/tokens", "//v1/tokens", "/v1//tokens", "/v1/./tokens", "/v1/jobs/../tokens", "/v1/%2e%2e/v1/tokens", "/v1/%2E/tokens", "/v1\\tokens", "/v1%5ctokens", "http://127.0.0.1/v1/tokens", "*"])(
    "refuses %s (400) instead of routing it",
    async (path) => {
      const a = await start();
      const res = await send(a, "GET", path);
      expect(res.status).toBe(400);
      expect(res.body).toEqual({ error: { code: "bad_request", message: "malformed request path" } });
    },
  );

  it("routes plain paths, with a trailing slash and a query string, and keeps encoded characters inside one parameter", async () => {
    const a = await start();
    expect((await send(a, "GET", "/v1/tokens")).status).toBe(200);
    expect((await send(a, "GET", "/v1/tokens/")).status).toBe(200);
    expect((await send(a, "GET", "/v1/jobs?limit=1")).status).toBe(200);
    expect((await send(a, "GET", "/v1/jobs/a%2Fb")).body.error.message).toBe("job a/b not found");
    expect((await send(a, "GET", "/v1/jobs?limit=0&x=1")).body.error.message).toBe("limit must be a positive integer");
  });
});

describe("x-request-id", () => {
  it("echoes a reasonable id, and replaces an over-long or odd one with its own", async () => {
    const a = await start();
    expect((await send(a, "GET", "/health", { "x-request-id": "req-123.abc:7" })).headers["x-request-id"]).toBe("req-123.abc:7");
    const long = (await send(a, "GET", "/health", { "x-request-id": "a".repeat(8000) })).headers["x-request-id"] as string;
    expect(long).toMatch(/^[0-9a-f-]{36}$/);
    expect((await send(a, "GET", "/health", { "x-request-id": "a".repeat(129) })).headers["x-request-id"]).toMatch(/^[0-9a-f-]{36}$/);
    expect((await send(a, "GET", "/health", { "x-request-id": "<script>" })).headers["x-request-id"]).toMatch(/^[0-9a-f-]{36}$/);
  });
});

describe("timeouts and the connection cap", () => {
  /** A raw connection; resolves `closed` with how long the server took to close it. */
  function open(a: Api) {
    const s = connect(port(a), "127.0.0.1");
    sockets.push(s);
    const opened = Date.now();
    let data = "";
    s.on("data", (c) => (data += c));
    s.on("error", () => undefined);
    const closed = new Promise<number>((r) => s.on("close", () => r(Date.now() - opened)));
    const ready = new Promise<void>((r) => s.on("connect", () => r()));
    return { s, closed, ready, data: () => data };
  }

  it("closes a connection whose headers never finish (slowloris) after httpHeadersTimeoutMs", async () => {
    const a = await start({ httpHeadersTimeoutMs: 300, httpRequestTimeoutMs: 600 });
    const c = open(a);
    await c.ready;
    c.s.write("GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Slow: ");
    const ms = await c.closed;
    expect(ms).toBeLessThan(3000);
    // A 408 if the headers timeout fires first, nothing if the idle-socket timeout does.
    expect(c.data()).toMatch(/^$|^HTTP\/1\.1 408/);
  });

  it("closes a connection whose body never finishes after httpRequestTimeoutMs", async () => {
    const a = await start({ httpHeadersTimeoutMs: 300, httpRequestTimeoutMs: 600 });
    const c = open(a);
    await c.ready;
    c.s.write("POST /v1/jobs HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{");
    expect(await c.closed).toBeLessThan(3000);
  });

  it("closes connections beyond httpMaxConnections as they arrive, and serves the rest", async () => {
    const a = await start({ httpMaxConnections: 2 });
    const first = open(a);
    const second = open(a);
    await Promise.all([first.ready, second.ready]);
    // Both are held by the server once a request has started on them.
    first.s.write("GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n");
    second.s.write("GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\n");
    await new Promise((r) => setTimeout(r, 50));
    const third = open(a);
    expect(await third.closed).toBeLessThan(2000);
    expect(third.data()).toBe("");
    // The held connections still work.
    first.s.write("\r\n");
    await new Promise((r) => setTimeout(r, 100));
    expect(first.data()).toMatch(/^HTTP\/1\.1 200/);
  });
});
