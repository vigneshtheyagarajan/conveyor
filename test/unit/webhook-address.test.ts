import { describe, expect, it } from "vitest";
import { forbiddenReason, parseIPv6 } from "../../src/webhooks/address.js";
import { checkUrl } from "../../src/webhooks/transport.js";

describe("forbiddenReason", () => {
  it.each([
    // IPv4
    ["127.0.0.1", "loopback"],
    ["127.255.255.254", "loopback"],
    ["0.0.0.0", "unspecified"],
    ["10.1.2.3", "private"],
    ["172.16.0.1", "private"],
    ["172.31.255.255", "private"],
    ["192.168.0.1", "private"],
    ["169.254.10.10", "link-local"],
    ["169.254.169.254", "metadata"],
    ["168.63.129.16", "metadata"],
    ["100.100.100.200", "metadata"],
    ["100.64.0.1", "cgnat"],
    ["100.127.255.255", "cgnat"],
    ["224.0.0.1", "multicast"],
    ["239.255.255.250", "multicast"],
    ["255.255.255.255", "reserved"],
    ["240.0.0.1", "reserved"],
    ["192.0.2.1", "reserved"],
    ["198.18.0.1", "reserved"],
    // IPv6
    ["::1", "loopback"],
    ["::", "unspecified"],
    ["fe80::1", "link-local"],
    ["fe80::1%eth0", "link-local"],
    ["fc00::1", "unique-local"],
    ["fd12:3456::1", "unique-local"],
    ["fd00:ec2::254", "metadata"],
    ["ff02::1", "multicast"],
    ["fec0::1", "private"],
    ["2001:db8::1", "reserved"],
    ["100::1", "reserved"],
    ["4000::1", "reserved"],
    // IPv6 forms of IPv4 addresses: judged by the IPv4 address inside
    ["::ffff:127.0.0.1", "loopback"],
    ["::ffff:7f00:1", "loopback"],
    ["0:0:0:0:0:ffff:7f00:0001", "loopback"],
    ["::ffff:169.254.169.254", "metadata"],
    ["::ffff:10.0.0.1", "private"],
    ["64:ff9b::127.0.0.1", "loopback"],
    ["64:ff9b::a9fe:a9fe", "metadata"],
    ["2002:7f00:0001::1", "loopback"],
    ["2002:c0a8:0101::1", "private"],
    ["[::1]", "loopback"],
    // not an address
    ["localhost", "invalid"],
    ["", "invalid"],
  ])("%s is forbidden (%s)", (ip, reason) => {
    expect(forbiddenReason(ip)).toBe(reason);
  });

  it.each(["8.8.8.8", "1.1.1.1", "172.32.0.1", "100.128.0.1", "169.253.255.255", "2606:4700:4700::1111", "::ffff:8.8.8.8", "64:ff9b::808:808", "2002:808:808::1"])(
    "%s is allowed",
    (ip) => {
      expect(forbiddenReason(ip)).toBeUndefined();
    },
  );

  it("parses IPv6 in every notation to the same bytes", () => {
    const bytes = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 127, 0, 0, 1];
    for (const form of ["::ffff:127.0.0.1", "::ffff:7f00:1", "0:0:0:0:0:ffff:7f00:1", "[::ffff:7f00:1]"]) expect(parseIPv6(form)).toEqual(bytes);
    expect(parseIPv6("1:2:3:4:5:6:7:8")).toEqual([0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0, 6, 0, 7, 0, 8]);
    expect(parseIPv6("not-an-address")).toBeUndefined();
  });
});

describe("checkUrl", () => {
  const strict = { allowPrivate: false, requireHttps: false };

  // The URL parser turns every IPv4 spelling into a dotted quad before the check sees it.
  it.each([
    "http://127.0.0.1/",
    "http://2130706433/", // decimal
    "http://0x7f000001/", // hex
    "http://0x7f.0.0.1/",
    "http://0177.0.0.1/", // octal
    "http://127.1/", // short
    "http://[::1]/",
    "http://[::ffff:127.0.0.1]/",
    "http://[0:0:0:0:0:ffff:7f00:1]/",
    "http://169.254.169.254/latest/meta-data/",
    "http://[fd00:ec2::254]/",
    "http://0.0.0.0:8080/",
    "http://100.64.1.1/",
    "https://10.0.0.1:6443/",
    "http://[fe80::1]/",
    "http://224.0.0.1/",
  ])("refuses %s", (url) => {
    expect(() => checkUrl(url, strict)).toThrow(/is not allowed/);
  });

  it("refuses credentials in the URL, other schemes, and over-long URLs", () => {
    expect(() => checkUrl("https://user:pass@example.test/", strict)).toThrow("url must not contain a user name or password");
    expect(() => checkUrl("https://user@example.test/", strict)).toThrow("url must not contain a user name or password");
    expect(() => checkUrl("file:///etc/passwd", strict)).toThrow("url must be http or https");
    expect(() => checkUrl(`https://example.test/${"a".repeat(2048)}`, strict)).toThrow("url must be at most 2048 characters");
  });

  it("refuses http:// when https is required", () => {
    expect(() => checkUrl("http://example.test/", { allowPrivate: false, requireHttps: true })).toThrow("url must be https");
    expect(checkUrl("https://example.test/", { allowPrivate: false, requireHttps: true }).hostname).toBe("example.test");
  });

  it("allows private addresses only when told to (development), and never credentials", () => {
    expect(checkUrl("http://127.0.0.1:9000/", { allowPrivate: true, requireHttps: false }).port).toBe("9000");
    expect(() => checkUrl("http://u:p@127.0.0.1/", { allowPrivate: true, requireHttps: false })).toThrow("user name or password");
  });
});
