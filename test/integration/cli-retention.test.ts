// The CLI's retention, archive, replay and purge commands (docs/retention.md), in-process against a
// temporary SQLite file, as cli.test.ts runs the others.
import { readFileSync, writeFileSync } from "node:fs";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { main } from "../../src/cli/index.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import type { Job } from "../../src/core/types.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { tempDir } from "../helpers.js";
import { makeJob } from "./store-contract.js";

const DAY = 24 * 3600 * 1000;
let tmp: ReturnType<typeof tempDir>;
let db: string;

beforeEach(() => {
  tmp = tempDir();
  db = tmp.file();
  vi.stubEnv("CONVEYOR_DB", "");
  vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
  vi.stubEnv("CONVEYOR_DATABASE_URL", "");
  vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "");
  vi.stubEnv("CONVEYOR_RETENTION_MS", "");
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

/** Change the database behind the CLI's back (the default tenant's view, and the store). */
async function withStore<T>(fn: (store: TenantStore, root: SqliteStore) => Promise<T>): Promise<T> {
  const store = new SqliteStore(db);
  try {
    await store.migrate();
    return await fn(store.forTenant(DEFAULT_TENANT), store);
  } finally {
    await store.close();
  }
}

/** Dead jobs of `queue`, dead `daysAgo` days ago, oldest first. */
const deadJobs = (queue: string, errors: string[], daysAgo = 3) =>
  withStore(async (s) => {
    const jobs: Job[] = [];
    for (const [i, lastError] of errors.entries()) {
      const j = makeJob({ queue, state: "dead", attempts: 3, lastError, finishedAt: Date.now() - daysAgo * DAY + i });
      await s.insertJob(j);
      jobs.push(j);
    }
    return jobs;
  });

describe("retention and retention-set", () => {
  it("shows a queue's settings, with the defaults they fall back to, and changes them", async () => {
    const shown = await cli("retention", "emails");
    expect(shown).toMatchObject({ code: 0, stderr: "" });
    expect(shown.stdout).toBe(
      [
        "queue emails (archive: off)",
        "STATE      MAX AGE         MAX COUNT",
        "completed  7d (default)    -",
        "cancelled  7d (default)    -",
        "dead       kept (default)  -",
        "",
      ].join("\n"),
    );
    const set = await cli("retention-set", "emails", "--completed-age", "2d", "--dead-age", "30d", "--dead-max", "100", "--archive", "on");
    expect(set.code).toBe(0);
    expect(set.stdout).toContain("queue emails (archive: on)");
    expect(set.stdout).toMatch(/completed\s+2d\s+-/);
    expect(set.stdout).toMatch(/dead\s+30d\s+100/);
    const json = await cli("retention-set", "emails", "--completed-age", "default", "--dead-max", "none", "--json");
    expect(JSON.parse(json.stdout)).toEqual({
      completedMaxAgeMs: null,
      cancelledMaxAgeMs: null,
      deadMaxAgeMs: 30 * DAY,
      completedMaxCount: null,
      cancelledMaxCount: null,
      deadMaxCount: null,
      archive: true,
    });
  });

  it("refuses settings that make no sense, changing nothing", async () => {
    expect(await cli("retention-set", "emails", "--archive", "maybe")).toMatchObject({ code: 1, stderr: expect.stringContaining('--archive must be on or off, got "maybe"') });
    expect(await cli("retention-set", "emails", "--dead-max", "0")).toMatchObject({ code: 1, stderr: expect.stringContaining("--dead-max must be >= 1") });
    expect(await cli("retention-set", "emails")).toMatchObject({ code: 1, stderr: expect.stringContaining("needs at least one setting") });
    expect(JSON.parse((await cli("retention", "emails", "--json")).stdout)).toMatchObject({ archive: false, deadMaxCount: null });
  });
});

describe("replay and purge", () => {
  it("replay: a dry run, then a limited run with a cursor to go on from", async () => {
    const jobs = await deadJobs("q", ["disk full", "disk full", "timeout"]);
    const dry = await cli("replay", "q", "--error", "disk", "--dry-run");
    expect(dry).toMatchObject({ code: 0, stdout: "dry run: 2 dead jobs match; this run would replay 2 and skip 0\n" });
    const first = await cli("replay", "q", "--error", "disk", "--limit", "1");
    const cursor = /--cursor (\S+)/.exec(first.stdout)![1]!;
    expect(first.stdout).toBe(`replayed 1 job\nmore: run again with --cursor ${cursor}\n`);
    const rest = JSON.parse((await cli("replay", "q", "--error", "disk", "--cursor", cursor, "--json")).stdout);
    expect(rest).toEqual({ dryRun: false, replayed: [jobs[1]!.id], skipped: [], cursor: null, quotaReached: false });
    expect(await withStore(async (s) => (await s.countJobs("q")).dead)).toBe(1);
    expect(await cli("replay", "q", "--rate", "fast")).toMatchObject({ code: 1, stderr: expect.stringContaining('--rate must be a positive number, got "fast"') });
    expect(await cli("replay", "q", "--died-before", "yesterday")).toMatchObject({ code: 1, stderr: expect.stringContaining("--died-before must be an ISO time") });
  });

  it("purge: shows what would go, refuses a wrong count, deletes with the right one", async () => {
    await deadJobs("q", ["boom", "boom"], 3);
    const recent = await deadJobs("q", ["boom"], 0);
    expect(await cli("purge", "q", "--died-before", "1d")).toMatchObject({ code: 0, stdout: "2 dead jobs would be deleted\nto delete them, run again with --confirm 2\n" });
    expect(await cli("purge", "q", "--died-before", "1d", "--confirm", "3")).toMatchObject({ code: 1, stderr: expect.stringContaining("2 match now, not the 3 confirmed") });
    const done = await cli("purge", "q", "--died-before", "1d", "--confirm", "2", "--json");
    expect(JSON.parse(done.stdout)).toEqual({ dryRun: false, matched: 2, kept: 0, deleted: 2, limit: 1000 });
    expect(await withStore(async (s) => (await s.listJobs({ queue: "q", limit: 10 })).items.map((j) => j.id))).toEqual([recent[0]!.id]);
  });
});

describe("help, refusals and counts", () => {
  const COMMANDS = ["retention", "retention-set", "retention-usage", "archive", "archive-restore", "archive-export", "archive-import", "archive-purge", "replay", "purge"];

  it.each(COMMANDS)("%s --help prints that command's usage, options and exit status", async (command) => {
    const res = await cli(command, "--help");
    expect(res).toMatchObject({ code: 0, stderr: "" });
    expect(res.stdout.startsWith(`Usage: conveyor ${command} `)).toBe(true);
    expect(res.stdout).toContain("Exit status: 0 when the call did what it said; 1 when it was refused or failed");
  });

  it("the main help points at them", async () => {
    expect((await cli("--help")).stdout).toContain("conveyor <command> --help shows one command's help");
  });

  it("exits 1 when a purge is refused: over its limit, or a wrong count; nothing is deleted", async () => {
    await deadJobs("q", ["boom", "boom", "boom"]);
    const dry = await cli("purge", "q", "--limit", "2");
    expect(dry).toMatchObject({
      code: 0,
      stdout: "3 dead jobs would be deleted\nthat is more than one purge may delete (--limit 2, at most 10000): narrow the filter or raise --limit\n",
    });
    expect(await cli("purge", "q", "--limit", "2", "--confirm", "3")).toMatchObject({ code: 1, stdout: "", stderr: expect.stringContaining("purge refused: 3 match, more than the 2 one purge may delete") });
    expect(await cli("archive-purge", "q", "--confirm", "1")).toMatchObject({ code: 1, stderr: expect.stringContaining("0 match now, not the 1 confirmed") });
    expect(await cli("purge", "q", "--limit", "60000")).toMatchObject({ code: 1, stderr: expect.stringContaining("--limit must be <= 10000, got 60000") });
    expect(await withStore(async (s) => (await s.countJobs("q")).dead)).toBe(3);
    expect(await cli("purge", "q", "--confirm", "3")).toMatchObject({ code: 0, stdout: "deleted 3 dead jobs\n" });
  });

  it("exits 1 when a replay stops at the tenant's job quota, saying so and where to go on", async () => {
    await deadJobs("q", ["boom", "boom"]);
    await withStore(async (_s, root) => root.updateTenant(DEFAULT_TENANT, { quotas: { maxUnfinishedJobs: 1 } }, Date.now()));
    const res = await cli("replay", "q");
    expect(res.code).toBe(1);
    expect(res.stdout).toMatch(/^replayed 1 job\nskipped \S+: quota maxUnfinishedJobs \(1\) reached\nstopped at the tenant's job quota\nmore: run again with --cursor \S+\n$/);
  });

  it("says how many it listed or exported", async () => {
    await withStore(async (s, root) => {
      await s.updateQueueRetention("r", { archive: true, completedMaxAgeMs: DAY }, Date.now());
      for (let i = 0; i < 2; i++) await s.insertJob(makeJob({ queue: "r", state: "completed", finishedAt: Date.now() - 10 * DAY + i }));
      await root.deleteExpiredJobs(Date.now() - 2 * DAY, { completedMaxAgeMs: DAY, cancelledMaxAgeMs: DAY, deadMaxAgeMs: 0 }, 100);
    });
    expect((await cli("archive", "r")).stdout).toContain("\n2 archived jobs shown, newest first\n");
    const exported = await cli("archive-export", "r");
    expect(exported).toMatchObject({ code: 0, stderr: "wrote 2 archived jobs\n" });
    expect(exported.stdout.trimEnd().split("\n")).toHaveLength(2);
  });
});

describe("retention-usage", () => {
  it("shows each queue's jobs by state, archive size and oldest finished and dead jobs, with --json", async () => {
    await deadJobs("q", ["boom"], 3);
    const shown = await cli("retention-usage");
    expect(shown.code).toBe(0);
    const [head, row] = shown.stdout.trimEnd().split("\n");
    expect(head).toMatch(/^QUEUE\s+WAITING\s+ACTIVE\s+DELAYED\s+BLOCKED\s+COMPLETED\s+CANCELLED\s+DEAD\s+ARCHIVED\s+OLDEST FINISHED\s+OLDEST DEAD$/);
    expect(row).toMatch(/^q\s+0\s+0\s+0\s+0\s+0\s+0\s+1\s+0\s+-\s+(2|3)d$/);
    const json = JSON.parse((await cli("retention-usage", "q", "--json")).stdout);
    expect(json).toEqual([expect.objectContaining({ queue: "q", archived: 0, oldestFinishedAt: null, counts: expect.objectContaining({ dead: 1 }) })]);
  });
});

describe("the archive", () => {
  /** Archive `n` completed jobs of `queue` (finished 10 days ago), archived 2 days ago. */
  const archived = (queue: string, n: number) =>
    withStore(async (s, root) => {
      await s.updateQueueRetention(queue, { archive: true, completedMaxAgeMs: DAY }, Date.now());
      const jobs: Job[] = [];
      for (let i = 0; i < n; i++) {
        const j = makeJob({ queue, state: "completed", finishedAt: Date.now() - 10 * DAY + i, result: { i } });
        await s.insertJob(j);
        jobs.push(j);
      }
      await root.deleteExpiredJobs(Date.now() - 2 * DAY, { completedMaxAgeMs: DAY, cancelledMaxAgeMs: DAY, deadMaxAgeMs: 0 }, 100);
      return jobs;
    });

  it("lists, exports, purges, imports and restores", async () => {
    const jobs = await archived("reports", 3);
    const listed = await cli("archive", "reports");
    expect(listed.code).toBe(0);
    expect(listed.stdout.split("\n")[0]).toMatch(/^ID\s+NAME\s+STATE\s+FINISHEDAT\s+ARCHIVEDAT\s+REASON\s+LASTERROR$/);
    for (const j of jobs) expect(listed.stdout).toContain(j.id);

    const file = tmp.file("reports.jsonl");
    expect(await cli("archive-export", "reports", "--out", file, "--older-than", "1d", "--limit", "2")).toMatchObject({ code: 0, stdout: `wrote 2 archived jobs to ${file}\n` });
    const lines = readFileSync(file, "utf8").trimEnd().split("\n");
    expect(lines.map((l) => JSON.parse(l).job.id)).toEqual([jobs[2]!.id, jobs[1]!.id]); // newest first
    expect(await cli("archive-export", "reports", "--out", tmp.file("none.jsonl"), "--older-than", "3d")).toMatchObject({ stdout: expect.stringContaining("wrote 0 archived jobs") });

    expect(await cli("archive-purge", "reports")).toMatchObject({ stdout: "3 archived jobs would be deleted\nto delete them, run again with --confirm 3\n" });
    expect(await cli("archive-purge", "reports", "--confirm", "3")).toMatchObject({ code: 0, stdout: "deleted 3 archived jobs\n" });
    expect(await cli("archive-import", file)).toMatchObject({ code: 0, stdout: "imported 2, skipped 0\n" });
    expect(JSON.parse((await cli("archive-import", file, "--json")).stdout)).toEqual({
      imported: 0,
      skipped: [jobs[2]!, jobs[1]!].map((j) => ({ jobId: j.id, reason: "already in the archive" })),
    });

    expect(await cli("archive-restore", jobs[1]!.id)).toMatchObject({ code: 0, stdout: `restored ${jobs[1]!.id} (completed)\n` });
    expect(await withStore(async (s) => (await s.getJob(jobs[1]!.id))?.result)).toEqual({ i: 1 });
    expect(await cli("archive-restore", jobs[1]!.id)).toMatchObject({ code: 1, stderr: expect.stringContaining("not found") });
  });

  it("archive-import refuses a file that isn't an export, naming the line", async () => {
    const file = tmp.file("bad.jsonl");
    writeFileSync(file, '{"job":{"id":"x"}}\nnot json\n');
    expect(await cli("archive-import", file)).toMatchObject({ code: 1, stderr: expect.stringContaining("line 2: not JSON") });
    writeFileSync(file, '{"job":{"id":"x"}}\n');
    expect(await cli("archive-import", file)).toMatchObject({ code: 1, stderr: expect.stringContaining("item 1: not an archived job") });
  });
});
