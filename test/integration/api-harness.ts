// A real ApiServer on 127.0.0.1 (random port) over an in-memory store with a ManualClock.
// The API is tested over real HTTP because status codes, headers and body handling are the
// contract. No sleeps.
import { expect } from "vitest";
import { ApiServer } from "../../src/api/server.js";
import { createSystemToken, createToken } from "../../src/api/auth.js";
import type { Scope } from "../../src/core/types.js";
import type { ConveyorConfig } from "../../src/core/config.js";
import type { Logger } from "../../src/core/logger.js";
import { conveyorMetrics } from "../../src/metrics/conveyor-metrics.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { WebhookDispatcher, type FetchLike } from "../../src/webhooks/dispatcher.js";
import type { Resolver } from "../../src/webhooks/transport.js";
import { manualClock, setup } from "../helpers.js";
import type { Store } from "../../src/storage/store.js";
import type { SqliteStore } from "../../src/storage/sqlite-store.js";

export interface ApiResponse<T = any> {
  status: number;
  headers: Headers;
  body: T;
  text: string;
}

export interface HarnessOptions {
  /** Create these tokens (of the default tenant) before the first request. */
  tokens?: Record<string, Scope[]>;
  /** Create system tokens with these names (their secrets go in `secrets` too). */
  systemTokens?: string[];
  /**
   * "required" (the default when `tokens` are given) or "disabled": the development opt-in
   * (insecureDisableAuth), the default without tokens, for tests about something other than auth.
   */
  auth?: "required" | "disabled";
  config?: Partial<ConveyorConfig>;
  maxBodyBytes?: number;
  metrics?: boolean;
  fetchImpl?: FetchLike;
  /** Deliver webhooks with the real transport (address checks included) instead of a stub fetch. */
  realTransport?: boolean;
  /** How the dispatcher resolves host names (tests point names at chosen addresses). */
  resolve?: Resolver;
  logger?: Logger;
  /** The store to serve (default: a new in-memory SQLite one); a StoreSpec's, to run on every backend. */
  store?: Store;
}

export async function startApi<S extends Store = SqliteStore>(opts: HarnessOptions & { store?: S } = {}) {
  const clock = manualClock();
  const auth = opts.auth ?? (opts.tokens || opts.systemTokens ? "required" : "disabled");
  const s = await setup<S>({ clock, config: { insecureDisableAuth: auth === "disabled", ...opts.config }, logger: opts.logger, store: opts.store });
  const scheduler = new Scheduler(s.conveyor);
  const webhooks = new WebhookDispatcher(s.conveyor, opts.fetchImpl ?? (opts.realTransport ? undefined : async () => new Response("ok")), { resolve: opts.resolve });
  const secrets: Record<string, string> = {};
  for (const [name, scopes] of Object.entries(opts.tokens ?? {})) {
    secrets[name] = (await createToken(s.conveyor.store, name, scopes, clock.now())).secret;
  }
  for (const name of opts.systemTokens ?? []) secrets[name] = (await createSystemToken(s.store, name, clock.now())).secret;
  const api = new ApiServer({
    conveyor: s.conveyor,
    broker: s.broker,
    scheduler,
    webhooks,
    metrics: opts.metrics ? conveyorMetrics(s.conveyor) : undefined,
    maxBodyBytes: opts.maxBodyBytes,
  });
  const { port } = await api.listen(0);
  const base = `http://127.0.0.1:${port}`;

  /** Send a request. `body` is JSON-encoded unless it is a string. `as` picks a token by name. */
  async function req<T = any>(
    method: string,
    path: string,
    init: { body?: unknown; as?: string; token?: string; headers?: Record<string, string> } = {},
  ): Promise<ApiResponse<T>> {
    const headers: Record<string, string> = { ...init.headers };
    const token = init.token ?? (init.as ? secrets[init.as] : undefined);
    if (token) headers.authorization = `Bearer ${token}`;
    let body: string | undefined;
    if (init.body !== undefined && method !== "GET" && method !== "HEAD") {
      body = typeof init.body === "string" ? init.body : JSON.stringify(init.body);
      headers["content-type"] ??= "application/json";
    }
    const controller = new AbortController();
    const res = await fetch(base + path, { method, headers, body, signal: controller.signal });
    // An event stream never ends: take its status and headers, then hang up.
    if (res.headers.get("content-type")?.startsWith("text/event-stream")) {
      controller.abort();
      return { status: res.status, headers: res.headers, body: undefined as T, text: "" };
    }
    const text = await res.text();
    let parsed: unknown = text;
    try {
      parsed = text ? JSON.parse(text) : undefined;
    } catch {
      // not JSON (e.g. /metrics)
    }
    return { status: res.status, headers: res.headers, body: parsed as T, text };
  }

  // `store` is the default tenant's view (what the API works in: the same object as
  // conveyor.store); `system` is the store itself.
  return { ...s, store: s.conveyor.store, system: s.store, clock, scheduler, webhooks, api, base, secrets, req, close: () => api.close() };
}

export type Api = Awaited<ReturnType<typeof startApi>>;

/** The error body every failing endpoint must return. */
export function errorBody(code: string, message?: string | RegExp) {
  return {
    error: {
      code,
      message: message === undefined ? expect.any(String) : typeof message === "string" ? message : expect.stringMatching(message),
    },
  };
}
