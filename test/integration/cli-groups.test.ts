// Job groups in the CLI: enqueue --group, queue-set's per-group limits, and `groups <queue>`. The
// CLI's main() in-process against a temporary SQLite file, as in cli.test.ts.
import { readFileSync, writeFileSync } from "node:fs";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { main } from "../../src/cli/index.js";
import { tempDir } from "../helpers.js";

let tmp: ReturnType<typeof tempDir>;
let db: string;

beforeEach(() => {
  tmp = tempDir();
  db = tmp.file();
  vi.stubEnv("CONVEYOR_DB", "");
  vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
  vi.stubEnv("CONVEYOR_DATABASE_URL", "");
  vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "");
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

describe("job groups in the CLI", () => {
  it("enqueue --group puts the job in a group", async () => {
    expect(JSON.parse((await cli("enqueue", "q", "x", "--group", "acme", "--json")).stdout)).toMatchObject({ queue: "q", group: "acme" });
    expect("group" in JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout)).toBe(false);
    expect(await cli("enqueue", "q", "x", "--group", "g".repeat(129))).toMatchObject({ code: 1, stderr: "error: group must be a string of at most 128 characters\n" });
  });

  it("queue-set sets the per-group limits, and 0 clears one", async () => {
    const set = await cli("queue-set", "q", "--group-concurrency", "2", "--group-rate-max", "5", "--group-rate-interval", "1000");
    expect(set.code).toBe(0);
    expect(JSON.parse(set.stdout)).toMatchObject({ name: "q", groupConcurrency: 2, groupRateLimitMax: 5, groupRateLimitIntervalMs: 1000 });
    const cleared = JSON.parse((await cli("queue-set", "q", "--group-concurrency", "0", "--group-rate-max", "0")).stdout);
    expect(["groupConcurrency", "groupRateLimitMax"].filter((k) => k in cleared)).toEqual([]);
    expect(cleared.groupRateLimitIntervalMs).toBe(1000);
    expect((await cli("queue-set", "q", "--group-concurrency", "two")).stderr).toContain("--group-concurrency");
    expect((await cli("queue-set", "q", "--group-rate-max", "3", "--group-rate-interval", "0")).stderr).toBe("error: groupRateLimitIntervalMs is required when groupRateLimitMax is set\n");
  });

  it("queue-set --aging takes a duration, and 0 or none turns aging off", async () => {
    expect(JSON.parse((await cli("queue-set", "q", "--aging", "10m")).stdout)).toMatchObject({ name: "q", agingMs: 600_000 });
    expect(JSON.parse((await cli("queue-set", "q", "--aging", "2h", "--json")).stdout)).toMatchObject({ agingMs: 7_200_000 });
    expect("agingMs" in JSON.parse((await cli("queue-set", "q", "--aging", "none")).stdout)).toBe(false);
    await cli("queue-set", "q", "--aging", "1d");
    expect("agingMs" in JSON.parse((await cli("queue-set", "q", "--aging", "0")).stdout)).toBe(false);
    expect(await cli("queue-set", "q", "--aging", "soon")).toMatchObject({ code: 1, stderr: expect.stringContaining('--aging must be a number followed by s, m, h or d (e.g. 30d), got "soon"') });
  });

  it("groups lists a queue's groups as a table, or a page as JSON that --cursor continues", async () => {
    await cli("queue-set", "q", "--group-concurrency", "1");
    for (const group of ["a", "a", "b"]) await cli("enqueue", "q", "x", "--group", group);
    const shown = await cli("groups", "q");
    expect(shown.code).toBe(0);
    const lines = shown.stdout.trimEnd().split("\n");
    expect(lines[0]).toMatch(/^GROUP\s+WAITING\s+RUNNING\s+ATCONCURRENCYLIMIT\s+ATRATELIMIT\s+LASTSERVEDAT$/);
    expect(lines.slice(1)).toEqual([expect.stringMatching(/^a\s+2\s+0\s+false\s+false\s+-$/), expect.stringMatching(/^b\s+1\s+0\s+false\s+false\s+-$/)]);
    const first = JSON.parse((await cli("groups", "q", "--limit", "1", "--json")).stdout);
    expect({ groups: first.items.map((g: { group: string }) => g.group), next: first.nextCursor }).toEqual({ groups: ["a"], next: "a" });
    const second = JSON.parse((await cli("groups", "q", "--limit", "1", "--cursor", first.nextCursor, "--json")).stdout);
    expect({ groups: second.items.map((g: { group: string }) => g.group), next: second.nextCursor }).toEqual({ groups: ["b"], next: null });
    expect(await cli("groups")).toMatchObject({ code: 1, stderr: expect.stringContaining("queue is required") });
    expect((await cli("groups", "empty")).stdout).toBe("(none)\n");
  });
});

describe("fairness commands: help, refusals and results", () => {
  it("each fairness command has its own --help, and exits 0", async () => {
    for (const [command, mentions] of [
      ["queue-set", ["--group-concurrency n", "--aging duration", "0 or none turns aging off"]],
      ["groups", ["--cursor", "last served"]],
      ["queues-export", ["conveyor-queue-settings", "no token bucket"]],
      ["queues-import", ["all", "nothing changes", "overwrote"]],
    ] as const) {
      const res = await cli(command, "--help");
      expect({ command, code: res.code }).toEqual({ command, code: 0 });
      for (const m of mentions) expect(res.stdout).toContain(m);
    }
    expect((await cli("--help")).stdout).toContain("queues-import <file|->");
  });

  it("a refused or failed call exits 1 with the reason, and changes nothing", async () => {
    expect(await cli("queue-set", "q")).toMatchObject({ code: 1, stderr: expect.stringContaining("queue-set needs at least one setting") });
    expect(await cli("queue-set", "bad name", "--aging", "1m")).toMatchObject({ code: 1, stderr: "error: invalid queue name\n" });
    expect(await cli("groups", "bad name")).toMatchObject({ code: 1, stderr: "error: invalid queue name\n" });
    expect(await cli("groups", "q", "--tenant", "nope")).toMatchObject({ code: 1, stderr: expect.stringContaining("nope") });
    expect(await cli("queues-import", tmp.file("missing.json"))).toMatchObject({ code: 1, stderr: expect.stringContaining("could not read settings from") });
    writeFileSync(tmp.file("bad.json"), JSON.stringify({ format: "conveyor-queue-settings", version: 1, tenant: "default", exportedAt: "", queues: [{ name: "q", agingMs: -5 }] }));
    expect(await cli("queues-import", tmp.file("bad.json"))).toMatchObject({ code: 1, stderr: "error: queues[0] (q): agingMs must be a non-negative integer, got -5\n" });
    expect(JSON.parse((await cli("queues-export")).stdout).queues).toEqual([]);
  });

  it("prints what happened: queue-set's change, enqueue's group, the next page of groups", async () => {
    const set = await cli("queue-set", "q", "--group-concurrency", "2", "--aging", "10m");
    expect({ code: set.code, stderr: set.stderr }).toEqual({ code: 0, stderr: "queue q: groupConcurrency unset → 2, agingMs unset → 600000\n" });
    expect((await cli("queue-set", "q", "--aging", "10m")).stderr).toBe("queue q: no change\n");
    expect((await cli("enqueue", "q", "x", "--group", "acme")).stdout).toMatch(/^enqueued \S+ \(waiting, group acme\)\n$/);
    await cli("enqueue", "q", "x", "--group", "bravo");
    const page = await cli("groups", "q", "--limit", "1");
    expect(page.stdout.trimEnd().split("\n").at(-1)).toBe("more: conveyor groups q --cursor acme");
  });

  it("the next-page hint quotes a group name the shell would split, and keeps --tenant", async () => {
    await cli("tenants", "create", "acme");
    await cli("enqueue", "q", "x", "--group", "it's mine", "--tenant", "acme");
    await cli("enqueue", "q", "x", "--group", "zed", "--tenant", "acme");
    const page = await cli("groups", "q", "--limit", "1", "--tenant", "acme");
    expect(page.stdout.trimEnd().split("\n").at(-1)).toBe(`more: conveyor groups q --cursor 'it'\\''s mine' --tenant acme`);
    const next = await cli("groups", "q", "--limit", "1", "--tenant", "acme", "--cursor", "it's mine", "--json");
    expect(JSON.parse(next.stdout).items.map((g: { group: string }) => g.group)).toEqual(["zed"]);
  });

  it("audit shows what a queue.update changed (JSON field, and a column in text)", async () => {
    await cli("queue-set", "q", "--group-concurrency", "2");
    await cli("queue-set", "q", "--group-concurrency", "0", "--aging", "1m");
    const rows = JSON.parse((await cli("audit", "--action", "queue.update", "--json")).stdout);
    expect(rows.map((r: { changes: unknown }) => r.changes)).toEqual([
      { groupConcurrency: { from: 2, to: null }, agingMs: { from: null, to: 60000 } },
      { groupConcurrency: { from: null, to: 2 } },
    ]);
    const text = (await cli("audit", "--action", "queue.update")).stdout;
    expect(text).toMatch(/REQUESTID\s+CHANGES/);
    expect(text).toContain("groupConcurrency 2->unset, agingMs unset->60000");
    await cli("pause", "other");
    expect(JSON.parse((await cli("audit", "--action", "queue.pause", "--json")).stdout)[0]).not.toHaveProperty("changes");
    expect((await cli("audit", "--action", "queue.pause")).stdout).not.toMatch(/CHANGES/);
  });

  it("queues-export and queues-import move the settings to another tenant, saying what was overwritten", async () => {
    await cli("queue-set", "emails", "--rate-max", "10", "--rate-interval", "1000", "--group-concurrency", "2", "--aging", "1h");
    const exported = await cli("queues-export", "--out", tmp.file("settings.json"));
    expect({ code: exported.code, stderr: exported.stderr }).toEqual({ code: 0, stderr: `exported the settings of 1 queue of tenant default to ${tmp.file("settings.json")}\n` });
    expect((await cli("tenants", "create", "acme")).code).toBe(0);
    await cli("queue-set", "emails", "--aging", "5m", "--tenant", "acme");
    const imported = await cli("queues-import", tmp.file("settings.json"), "--tenant", "acme");
    expect({ code: imported.code, stdout: imported.stdout }).toEqual({
      code: 0,
      stdout: "emails: rateLimitMax unset → 10, rateLimitIntervalMs unset → 1000, groupConcurrency unset → 2, agingMs 300000 → 3600000 (overwrote)\nimported the settings of 1 queue into tenant acme; 1 setting overwritten\n",
    });
    const json = JSON.parse((await cli("queues-import", tmp.file("settings.json"), "--tenant", "acme", "--json")).stdout);
    expect(json).toEqual({ tenant: "acme", queues: [{ name: "emails", created: false, changes: {}, overwrote: [] }] });
    expect(JSON.parse((await cli("queues-export", "--tenant", "acme")).stdout).queues).toEqual(JSON.parse(readFileSync(tmp.file("settings.json"), "utf8")).queues);
  });
});
