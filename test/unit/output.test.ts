import { afterEach, describe, expect, it, vi } from "vitest";
import { cliJson, print, table } from "../../src/cli/output.js";

describe("table", () => {
  it("prints (none) for no rows", () => {
    expect(table([], ["id"])).toBe("(none)");
  });

  it("aligns columns under upper-cased headers and trims trailing space", () => {
    const out = table(
      [
        { id: "a1", state: "waiting", attempts: 0 },
        { id: "b", state: "completed", attempts: 12 },
      ],
      ["id", "state", "attempts"],
    );
    expect(out).toBe(["ID  STATE      ATTEMPTS", "a1  waiting    0", "b   completed  12"].join("\n"));
  });

  it("formats nulls, timestamps and objects", () => {
    const out = table([{ a: null, b: undefined, t: Date.UTC(2026, 0, 5, 12), o: { x: 1 }, n: 42 }], ["a", "b", "t", "o", "n"]);
    expect(out.split("\n")[1]).toBe('-  -  2026-01-05T12:00:00Z  {"x":1}  42');
  });

  it("keeps sub-second precision when a timestamp has it", () => {
    expect(table([{ t: Date.UTC(2026, 0, 5, 12) + 5 }], ["t"]).split("\n")[1]).toBe("2026-01-05T12:00:00.005Z");
  });
});

describe("print", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("writes strings as-is and everything else (or --json) as pretty JSON", () => {
    const out: string[] = [];
    vi.spyOn(process.stdout, "write").mockImplementation((chunk) => (out.push(String(chunk)), true));
    print("hello", false);
    print("hello", true);
    print({ a: 1 }, false);
    expect(out).toEqual(["hello\n", '"hello"\n', '{\n  "a": 1\n}\n']);
  });
});

describe("cliJson", () => {
  it("leaves out unset deadlines (a job's null expireAfterMs and expiresAt, a queue's 0 default), and keeps a token's null expiresAt", () => {
    const job = { id: "j", tenantId: "default", expiresAt: null, expireAfterMs: null, runAt: 1 };
    expect(JSON.parse(cliJson(job))).toEqual({ id: "j", runAt: 1 });
    expect(JSON.parse(cliJson({ ...job, expiresAt: 5, expireAfterMs: 4 }))).toEqual({ id: "j", runAt: 1, expiresAt: 5, expireAfterMs: 4 });
    expect(JSON.parse(cliJson({ name: "q", defaultExpireAfterMs: 0 }))).toEqual({ name: "q" });
    expect(JSON.parse(cliJson({ name: "q", defaultExpireAfterMs: 9 }))).toEqual({ name: "q", defaultExpireAfterMs: 9 });
    expect(JSON.parse(cliJson({ id: "t", expiresAt: null, revokedAt: null }))).toEqual({ id: "t", expiresAt: null, revokedAt: null });
  });
});
