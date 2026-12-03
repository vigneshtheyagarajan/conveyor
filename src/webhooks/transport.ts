// How webhook deliveries reach the network, and the checks on where they may go.
//
// The address is checked where the connection is made: node:http resolves the host name through
// the `lookup` hook given here, and the hook refuses the connection unless every address the name
// resolves to is allowed. The socket then connects to an address the hook returned, so a name
// that resolves to a public address when it is registered and to 127.0.0.1 when a delivery is made
// (DNS rebinding) is refused at delivery. An IP-literal host never goes through `lookup`, so it is
// checked before the request. Redirects are never followed (node:http doesn't), and the response
// body is never read: the socket is destroyed as soon as the status line has arrived.
import dns from "node:dns";
import http from "node:http";
import https from "node:https";
import { isIP, type LookupFunction } from "node:net";
import { ValidationError } from "../core/errors.js";
import { AddressNotAllowedError, forbiddenReason } from "./address.js";

/** A resolved address of a host name. */
export interface ResolvedAddress {
  address: string;
  family: number;
}

/** Resolves a host name to every address it has (dns.lookup by default; replaceable in tests). */
export type Resolver = (hostname: string) => Promise<ResolvedAddress[]>;

export const systemResolver: Resolver = (hostname) => dns.promises.lookup(hostname, { all: true, verbatim: true });

export type FetchLike = (url: string, init: RequestInit) => Promise<Response>;

/** The longest webhook URL accepted. */
export const MAX_WEBHOOK_URL_LENGTH = 2048;

export interface UrlPolicy {
  /** Deliver to loopback, private and other internal addresses too (development and tests only). */
  allowPrivate: boolean;
  /** Refuse http:// URLs. */
  requireHttps: boolean;
}

/** The host of a URL without IPv6 brackets. */
const bareHost = (url: URL) => url.hostname.replace(/^\[|\]$/g, "");

/**
 * The checks that need no DNS: a well-formed http(s) URL (https only with `requireHttps`), no
 * credentials in it, not too long, and, unless private addresses are allowed, not an IP literal in
 * a forbidden range. Throws a ValidationError (AddressNotAllowedError for the address) if not.
 */
export function checkUrl(raw: string, policy: UrlPolicy): URL {
  if (typeof raw !== "string" || raw.length > MAX_WEBHOOK_URL_LENGTH) throw new ValidationError(`url must be at most ${MAX_WEBHOOK_URL_LENGTH} characters`);
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new ValidationError("url must be a valid URL");
  }
  if (url.protocol !== "https:" && url.protocol !== "http:") throw new ValidationError("url must be http or https");
  if (policy.requireHttps && url.protocol !== "https:") throw new ValidationError("url must be https (CONVEYOR_WEBHOOK_REQUIRE_HTTPS is set)");
  if (url.username || url.password) throw new ValidationError("url must not contain a user name or password");
  const host = bareHost(url);
  if (!host) throw new ValidationError("url must have a host");
  if (!policy.allowPrivate && isIP(host)) {
    const reason = forbiddenReason(host);
    if (reason) throw new ValidationError(new AddressNotAllowedError(host, host, reason).message);
  }
  return url;
}

/** Throws an AddressNotAllowedError if any of a host's addresses is forbidden. */
function checkAddresses(host: string, addresses: ResolvedAddress[]): void {
  for (const { address } of addresses) {
    const reason = forbiddenReason(address);
    if (reason) throw new AddressNotAllowedError(host, address, reason);
  }
}

/**
 * checkUrl, and for a host name (unless private addresses are allowed) every address it resolves
 * to now. For registration: the answer can change before a delivery, which checks again.
 */
export async function checkUrlAndResolve(raw: string, policy: UrlPolicy, resolve: Resolver): Promise<URL> {
  const url = checkUrl(raw, policy);
  const host = bareHost(url);
  if (policy.allowPrivate || isIP(host)) return url;
  let addresses: ResolvedAddress[];
  try {
    addresses = await resolve(host);
  } catch (err) {
    throw new ValidationError(`could not resolve ${host}: ${(err as { code?: string }).code ?? (err as Error).message}`);
  }
  if (addresses.length === 0) throw new ValidationError(`could not resolve ${host}`);
  try {
    checkAddresses(host, addresses);
  } catch (err) {
    throw new ValidationError((err as Error).message);
  }
  return url;
}

/**
 * A `lookup` for node:net that resolves with `resolve` and refuses (with an
 * AddressNotAllowedError) a name with any forbidden address, unless private addresses are allowed.
 */
export function guardedLookup(resolve: Resolver, allowPrivate: boolean): LookupFunction {
  return (hostname, options, callback) => {
    resolve(hostname).then(
      (all) => {
        if (!allowPrivate) checkAddresses(hostname, all);
        const family = options.family === 4 || options.family === 6 ? options.family : 0;
        const usable = family ? all.filter((a) => a.family === family) : all;
        if (usable.length === 0) {
          const err = Object.assign(new Error(`no address for ${hostname}`), { code: "ENOTFOUND" });
          return (callback as (e: Error) => void)(err);
        }
        if (options.all) (callback as (e: null, a: ResolvedAddress[]) => void)(null, usable);
        else (callback as (e: null, a: string, f: number) => void)(null, usable[0]!.address, usable[0]!.family);
      },
    ).catch((err: Error) => (callback as (e: Error) => void)(err));
  };
}

export interface GuardedFetchOptions extends UrlPolicy {
  resolve?: Resolver;
}

/**
 * The FetchLike webhooks are delivered with: a POST over node:http(s) that connects only to
 * allowed addresses (see the top of this file), follows no redirects (a 3xx is returned as it is),
 * and never reads the body. The Response has no body.
 */
export function guardedFetch(options: GuardedFetchOptions): FetchLike {
  const resolve = options.resolve ?? systemResolver;
  const lookup = guardedLookup(resolve, options.allowPrivate);
  return (raw, init) =>
    new Promise<Response>((resolvePromise, reject) => {
      let url: URL;
      try {
        url = checkUrl(raw, options);
      } catch (err) {
        return reject(err);
      }
      const client = url.protocol === "https:" ? https : http;
      const req = client.request(
        url,
        {
          method: init.method ?? "POST",
          headers: init.headers as http.OutgoingHttpHeaders,
          signal: init.signal ?? undefined,
          lookup,
          // A new connection for every delivery: a pooled socket would skip the address check.
          agent: false,
        },
        (res) => {
          const status = res.statusCode ?? 0;
          // The status is all a delivery needs: drop the body unread.
          res.destroy();
          if (status < 200 || status > 599) return reject(new Error(`invalid HTTP status ${status}`));
          resolvePromise(new Response(null, { status }));
        },
      );
      req.on("error", reject);
      req.end(typeof init.body === "string" ? init.body : undefined);
    });
}
