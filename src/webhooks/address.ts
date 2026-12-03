// Which IP addresses a webhook may be delivered to.
//
// A webhook URL is chosen by whoever registers it, and the delivery is made from inside the
// network Conveyor runs in, so without a check a webhook can reach what only Conveyor can:
// loopback services, the cloud metadata endpoint, private networks. forbiddenReason() decides on
// the address bytes, so every spelling of an address is caught: the URL parser turns decimal,
// hex, octal and short IPv4 forms ("2130706433", "0x7f000001", "0177.0.0.1", "127.1") into dotted
// quads, and IPv6 forms that embed an IPv4 address (IPv4-mapped, NAT64, 6to4) are judged by the
// IPv4 address inside.
import { isIPv4, isIPv6 } from "node:net";

export type ForbiddenReason =
  | "unspecified"
  | "loopback"
  | "private"
  | "link-local"
  | "metadata"
  | "cgnat"
  | "unique-local"
  | "multicast"
  | "reserved"
  | "invalid";

interface Range {
  /** The network, as bytes (4 or 16). */
  net: number[];
  bits: number;
  reason: ForbiddenReason;
}

const v4 = (cidr: string, reason: ForbiddenReason): Range => {
  const [ip, bits] = cidr.split("/");
  return { net: parseIPv4(ip!)!, bits: Number(bits), reason };
};
const v6 = (cidr: string, reason: ForbiddenReason): Range => {
  const [ip, bits] = cidr.split("/");
  return { net: parseIPv6(ip!)!, bits: Number(bits), reason };
};

/** Checked in order: more specific ranges first. */
const IPV4_RANGES: Range[] = [
  // Cloud metadata services. 169.254.169.254 (AWS, GCP, Azure, others) is link-local anyway;
  // Azure's wire server and Alibaba's metadata address are not in a private range.
  v4("169.254.169.254/32", "metadata"),
  v4("168.63.129.16/32", "metadata"),
  v4("100.100.100.200/32", "metadata"),
  v4("0.0.0.0/8", "unspecified"),
  v4("10.0.0.0/8", "private"),
  v4("100.64.0.0/10", "cgnat"),
  v4("127.0.0.0/8", "loopback"),
  v4("169.254.0.0/16", "link-local"),
  v4("172.16.0.0/12", "private"),
  v4("192.0.0.0/24", "reserved"), // IETF protocol assignments
  v4("192.0.2.0/24", "reserved"), // documentation
  v4("192.88.99.0/24", "reserved"), // 6to4 relay anycast (deprecated)
  v4("192.168.0.0/16", "private"),
  v4("198.18.0.0/15", "reserved"), // benchmarking
  v4("198.51.100.0/24", "reserved"), // documentation
  v4("203.0.113.0/24", "reserved"), // documentation
  v4("224.0.0.0/4", "multicast"),
  v4("240.0.0.0/4", "reserved"), // future use, and 255.255.255.255 (broadcast)
];

const IPV6_RANGES: Range[] = [
  v6("fd00:ec2::254/128", "metadata"), // AWS metadata over IPv6 (inside fc00::/7 too)
  v6("::/128", "unspecified"),
  v6("::1/128", "loopback"),
  v6("64:ff9b:1::/48", "private"), // local-use NAT64
  v6("100::/64", "reserved"), // discard-only
  v6("2001::/32", "reserved"), // Teredo (an obfuscated IPv4 address inside)
  v6("2001:db8::/32", "reserved"), // documentation
  v6("fc00::/7", "unique-local"),
  v6("fe80::/10", "link-local"),
  v6("fec0::/10", "private"), // site-local (deprecated)
  v6("ff00::/8", "multicast"),
];

/** IPv6 ranges that carry an IPv4 address: the bytes where it is, judged as IPv4. */
const EMBEDDED_IPV4: { range: Range; at: number }[] = [
  { range: v6("::ffff:0:0/96", "reserved"), at: 12 }, // IPv4-mapped
  { range: v6("::ffff:0:0:0/96", "reserved"), at: 12 }, // IPv4-translated
  { range: v6("64:ff9b::/96", "reserved"), at: 12 }, // NAT64 well-known prefix
  { range: v6("2002::/16", "reserved"), at: 2 }, // 6to4
];

const GLOBAL_UNICAST_V6 = v6("2000::/3", "reserved");

function inRange(bytes: number[], r: Range): boolean {
  if (bytes.length !== r.net.length) return false;
  let bits = r.bits;
  for (let i = 0; bits > 0; i++, bits -= 8) {
    const mask = bits >= 8 ? 0xff : (0xff << (8 - bits)) & 0xff;
    if ((bytes[i]! & mask) !== (r.net[i]! & mask)) return false;
  }
  return true;
}

/** Dotted-quad IPv4 as 4 bytes, or undefined. Only the canonical form: the URL parser and DNS give nothing else. */
export function parseIPv4(ip: string): number[] | undefined {
  if (!isIPv4(ip)) return undefined;
  return ip.split(".").map(Number);
}

/** IPv6 (with an optional zone, "%eth0", and an optional trailing dotted quad) as 16 bytes, or undefined. */
export function parseIPv6(input: string): number[] | undefined {
  let ip = input.replace(/^\[|\]$/g, "").replace(/%.*$/, "");
  if (!isIPv6(ip)) return undefined;
  // A trailing dotted quad ("::ffff:127.0.0.1") is the last two groups, written as IPv4.
  const lastColon = ip.lastIndexOf(":");
  const quad = parseIPv4(ip.slice(lastColon + 1));
  if (quad) ip = `${ip.slice(0, lastColon + 1)}${((quad[0]! << 8) | quad[1]!).toString(16)}:${((quad[2]! << 8) | quad[3]!).toString(16)}`;
  const halves = ip.split("::");
  const groups = (s: string) => (s === "" ? [] : s.split(":"));
  const left = groups(halves[0]!);
  const right = halves.length === 2 ? groups(halves[1]!) : [];
  const all = halves.length === 2 ? [...left, ...Array<string>(8 - left.length - right.length).fill("0"), ...right] : left;
  if (all.length !== 8) return undefined;
  return all.flatMap((g) => {
    const n = parseInt(g, 16);
    return [n >> 8, n & 0xff];
  });
}

/**
 * Why a webhook must not be delivered to `ip` (an IPv4 or IPv6 address, with or without
 * brackets), or undefined if it may be. Anything that isn't an IP address is "invalid".
 */
export function forbiddenReason(ip: string): ForbiddenReason | undefined {
  const b4 = parseIPv4(ip);
  if (b4) return IPV4_RANGES.find((r) => inRange(b4, r))?.reason;
  const b6 = parseIPv6(ip);
  if (!b6) return "invalid";
  for (const { range, at } of EMBEDDED_IPV4) {
    if (inRange(b6, range)) {
      const inner = b6.slice(at, at + 4).join(".");
      return forbiddenReason(inner);
    }
  }
  const known = IPV6_RANGES.find((r) => inRange(b6, r))?.reason;
  if (known) return known;
  // Everything else outside global unicast (2000::/3) is unassigned or special: no webhook there.
  if (!inRange(b6, GLOBAL_UNICAST_V6)) return "reserved";
  return undefined;
}

/** A delivery or registration refused because of where the URL points. */
export class AddressNotAllowedError extends Error {
  readonly code = "ERR_CONVEYOR_ADDRESS_NOT_ALLOWED";
  constructor(
    readonly host: string,
    readonly address: string,
    readonly reason: ForbiddenReason,
  ) {
    super(host === address ? `address ${address} is not allowed (${reason})` : `${host} resolves to ${address}, which is not allowed (${reason})`);
    this.name = "AddressNotAllowedError";
  }
}
