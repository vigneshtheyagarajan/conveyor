// The CLI's main() in-process, against a temporary database file. The long-running commands
// (serve, worker) are tested end to end in cli-e2e.test.ts.
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { main, workerNotes } from "../../src/cli/index.js";
import type { ImportReport } from "../../src/storage/transfer.js";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import type { Job } from "../../src/core/types.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import type { TenantStore } from "../../src/storage/store.js";
import { DEFAULT_TENANT, tenantId } from "../../src/core/tenant.js";
import { hashToken } from "../../src/api/auth.js";
import { checksumOf } from "../../src/storage/migrate.js";
import { chmodSync, existsSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { tempDir } from "../helpers.js";

let tmp: ReturnType<typeof tempDir>;
let db: string;

beforeEach(() => {
  tmp = tempDir();
  db = tmp.file();
  vi.stubEnv("CONVEYOR_DB", "");
  vi.stubEnv("CONVEYOR_LOG_LEVEL", "");
  // These tests are about SQLite: a PostgreSQL URL in the developer's environment must not apply.
  vi.stubEnv("CONVEYOR_DATABASE_URL", "");
  vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "");
});

afterEach(() => {
  vi.unstubAllEnvs();
  tmp.cleanup();
});

/** Run the CLI with --db pointing at the temp database. */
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

/** Look at the database the CLI wrote, without migrating it. */
async function withStoreUnmigrated<T>(fn: (store: SqliteStore) => T): Promise<T> {
  const store = new SqliteStore(db);
  try {
    return fn(store);
  } finally {
    await store.close();
  }
}

/** Look at the database the CLI wrote. */
/** Look at the default tenant's data (every CLI command works in it). */
async function withStore<T>(fn: (store: TenantStore, root: SqliteStore) => Promise<T>): Promise<T> {
  const store = new SqliteStore(db);
  try {
    await store.migrate();
    return await fn(store.forTenant(DEFAULT_TENANT), store);
  } finally {
    await store.close();
  }
}

const jobs = () => withStore(async (s) => (await s.listJobs({ limit: 500 })).items);

describe("help and usage errors", () => {
  // Previously `conveyor --help` printed the help and then exited with 1.
  it("--help prints usage and exits 0", async () => {
    const res = await cli("--help");
    expect(res.code).toBe(0);
    expect(res.stdout).toContain("Usage: conveyor <command> [options]");
    expect(res.stderr).toBe("");
    expect((await cli("enqueue", "--help")).code).toBe(0);
    expect((await cli("-h")).code).toBe(0);
  });

  it("no command prints usage and exits 1", async () => {
    const res = await main([]);
    expect(res).toBe(1);
  });

  it("an unknown command exits 1 with an error and a hint", async () => {
    const res = await cli("frobnicate");
    expect(res.code).toBe(1);
    expect(res.stderr).toBe("error: unknown command frobnicate\nrun `conveyor --help` for usage\n");
    expect(res.stdout).toBe("");
  });

  it("an unknown option exits 1 with an error", async () => {
    const res = await cli("jobs", "--bogus");
    expect(res.code).toBe(1);
    expect(res.stderr).toMatch(/^error: Unknown option '--bogus'/);
  });

  it.each([
    [["enqueue"], "queue is required"],
    [["enqueue", "q"], "job name is required"],
    [["job"], "job id is required"],
    [["pause"], "queue is required"],
    [["queue-set"], "queue is required"],
    [["schedule-add", "nightly", "--queue", "q", "--job", "j"], "--cron is required"],
    [["token-create", "ops"], "--scopes is required"],
    [["worker", "--queues", "q"], "--handlers is required"],
  ])("%j exits 1: %s", async (args, message) => {
    const res = await cli(...args);
    expect(res.code).toBe(1);
    expect(res.stderr).toBe(`error: ${message}\nrun \`conveyor --help\` for usage\n`);
  });
});

describe("number options", () => {
  // Previously these were passed through Number(): "abc" became NaN and "" became 0, giving
  // confusing validation errors, SQLite errors, silently wrong values, or (for the worker)
  // a worker with no job loops that did nothing.
  it.each([
    [["enqueue", "q", "x", "--delay", "abc"], "--delay"],
    [["enqueue", "q", "x", "--delay", ""], "--delay"],
    [["enqueue", "q", "x", "--priority", "high"], "--priority"],
    [["enqueue", "q", "x", "--priority", ""], "--priority"],
    [["enqueue", "q", "x", "--priority", "1.5"], "--priority"],
    [["jobs", "--limit", "abc"], "--limit"],
    [["dlq", "q", "--limit", "ten"], "--limit"],
    [["queue-set", "q", "--concurrency", "abc"], "--concurrency"],
    [["queue-set", "q", "--rate-max", "x"], "--rate-max"],
    [["queue-set", "q", "--rate-interval", "1s"], "--rate-interval"],
    [["queue-set", "q", "--max-attempts", "many"], "--max-attempts"],
    [["serve", "--port", "http"], "--port"],
  ])("%j is rejected with a clear message", async (args, flag) => {
    const res = await cli(...args);
    expect(res.code).toBe(1);
    expect(res.stderr).toMatch(new RegExp(`^error: ${flag} must be an integer, got "[^"]*"\\n`));
    expect(await jobs()).toEqual([]);
    expect(await withStore((s) => s.getQueue("q"))).toBeUndefined();
  });

  it("rejects a non-numeric worker concurrency instead of starting a worker that does nothing", async () => {
    const handlers = fileURLToPath(new URL("../fixtures/cli-handlers.mjs", import.meta.url));
    const running = cli("worker", "--handlers", handlers, "--queues", "q", "--concurrency", "abc");
    const settled = await Promise.race([running, new Promise((r) => setTimeout(() => r("still running"), 2000))]);
    if (settled === "still running") {
      process.emit("SIGINT"); // stop the worker the old code started
      await running;
    }
    expect(settled).toMatchObject({ code: 1, stderr: expect.stringMatching(/^error: --concurrency must be an integer, got "abc"/) });
  });

  it.each([
    [["jobs", "--limit", "0"], "error: --limit must be >= 1, got 0"],
    [["enqueue", "q", "x", "--delay=-5"], "error: --delay must be >= 0, got -5"],
    [["queue-set", "q", "--max-attempts", "0"], "error: --max-attempts must be >= 1, got 0"],
    [["serve", "--port", "70000"], "error: --port must be <= 65535, got 70000"],
    [["worker", "--queues", "q", "--handlers", "x.mjs", "--concurrency", "0"], "error: --concurrency must be >= 1, got 0"],
  ])("%j is out of range", async (args, message) => {
    const res = await cli(...args);
    expect(res.code).toBe(1);
    expect(res.stderr.split("\n")[0]).toBe(message);
  });

  it("rejects a delay over 100 years without writing anything", async () => {
    const res = await cli("enqueue", "q", "x", "--delay", "99999999999999999999");
    expect(res).toEqual({ code: 1, stdout: "", stderr: "error: delayMs must be at most 3155760000000 (100 years)\n" });
    expect(await jobs()).toEqual([]);
  });

  it("accepts negative priorities (written --priority=-5, as parseArgs requires) and zero", async () => {
    expect((await cli("enqueue", "q", "x", "--priority=-5", "--delay", "0")).code).toBe(0);
    expect((await jobs())[0]).toMatchObject({ priority: -5, state: "waiting" });
  });
});

describe("migrate", () => {
  it("creates the database", async () => {
    const res = await cli("migrate");
    expect(res).toEqual({ code: 0, stdout: `database ready at ${db}\n`, stderr: "" });
    expect(await withStore(async (_s, root) => root.db.prepare("PRAGMA user_version").get())).toEqual({ user_version: MIGRATIONS.length });
  });

  it("uses CONVEYOR_DB when --db is not given", async () => {
    vi.stubEnv("CONVEYOR_DB", db);
    const o = vi.spyOn(process.stdout, "write").mockImplementation(() => true);
    try {
      expect(await main(["migrate"])).toBe(0);
      expect(String(o.mock.calls[0]![0])).toBe(`database ready at ${db}\n`);
    } finally {
      o.mockRestore();
    }
  });

  it("refuses a database from a newer version", async () => {
    await withStore(async (_s, root) => root.db.exec("PRAGMA user_version = 99"));
    const res = await cli("migrate");
    expect(res.code).toBe(1);
    expect(res.stderr).toMatch(new RegExp(`^error: database schema version 99 is newer than this version of Conveyor supports \\(${MIGRATIONS.length}\\)`));
  });

  const checksum = (i: number) => checksumOf(MIGRATIONS[i]!);

  it("--status on a file that doesn't exist shows everything pending, without creating it", async () => {
    const res = await cli("migrate", "--status");
    expect(res.code).toBe(0);
    expect(res.stdout).toContain(`sqlite ${db} (does not exist yet): schema version 0, this release: ${MIGRATIONS.length}`);
    expect(res.stdout).toContain(`    1  jobs                                 ${checksum(0)}`);
    expect(res.stdout).toContain(`    9  job dependencies and flows           ${checksum(8)}`);
    expect(existsSync(db)).toBe(false);
  });

  it("--status shows what a database has, including migrations applied before history was kept", async () => {
    const legacy = new DatabaseSync(db);
    for (const sql of MIGRATIONS.slice(0, 7)) legacy.exec(sql);
    legacy.exec("PRAGMA user_version = 7");
    legacy.close();
    const before = readFileSync(db);
    const res = await cli("migrate", "--status");
    expect(res.code).toBe(0);
    expect(res.stdout).toContain(`    7  pending webhook deliveries index     ${checksum(6)}  UNRECORDED: recorded by the next \`conveyor migrate\``);
    expect(res.stdout).toMatch(/pending:\n {4}8 {2}one unfinished job per unique key/);
    expect(readFileSync(db)).toEqual(before); // read-only: not even switched to WAL
    const dry = await cli("migrate", "--dry-run");
    expect(dry.stdout).toContain("would record 7 migration(s) applied before history was kept: 1, 2, 3, 4, 5, 6, 7");
    expect(dry.stdout).toContain(`-- migration 8 (one unfinished job per unique key), sha256 ${checksum(7)}`);
    expect(dry.stdout).toContain("CREATE UNIQUE INDEX idx_jobs_unique_unfinished");
    expect(readFileSync(db)).toEqual(before);

    expect((await cli("migrate")).code).toBe(0);
    const after = JSON.parse((await cli("migrate", "--status", "--json")).stdout);
    expect(after).toMatchObject({ backend: "sqlite", exists: true, version: MIGRATIONS.length, pending: [], error: null });
    expect(after.applied.map((m: { status: string; appliedAt: number | null }) => [m.status, m.appliedAt === null])).toEqual(
      MIGRATIONS.map((_, i) => ["ok", i < 7]),
    );
    expect((await cli("migrate", "--dry-run")).stdout).toContain("nothing to run: the schema is up to date");
  });

  it("--status reports an edited migration and exits 1; migrate refuses it instead of running it again", async () => {
    expect((await cli("migrate")).code).toBe(0);
    await withStoreUnmigrated((s) => s.db.prepare("UPDATE schema_migrations SET checksum = 'edited' WHERE version = 2").run());
    const status = await cli("migrate", "--status");
    expect(status.code).toBe(1);
    expect(status.stdout).toContain(`    2  queues                               edited  CHANGED: this release's SQL has checksum ${checksum(1)}`);
    expect(status.stdout).toContain("error: migrate would refuse this database: migration 2 (queues) was changed after it was applied");
    const run = await cli("migrate");
    expect(run.code).toBe(1);
    expect(run.stderr).toContain("migration 2 (queues) was changed after it was applied");
  });

  it("with CONVEYOR_AUTO_MIGRATE=false, other commands refuse a database that is behind; migrate still migrates", async () => {
    vi.stubEnv("CONVEYOR_AUTO_MIGRATE", "false");
    const refused = await cli("jobs");
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain(`database schema version 0 is behind this version of Conveyor (${SCHEMA_VERSION}), and automatic migration is off`);
    expect((await cli("migrate")).code).toBe(0);
    expect((await cli("jobs")).code).toBe(0);
  });
});

describe("export", () => {
  // An export holds webhook secrets and token hashes: only its owner may read it.
  it("creates the file with mode 0600, and makes an existing file 0600 too", async () => {
    await cli("enqueue", "q", "x");
    const fresh = tmp.file("fresh.jsonl");
    const umask = process.umask(0o022); // the usual umask, which leaves new files world-readable (0644)
    try {
      expect((await cli("export", "--out", fresh)).code).toBe(0);
      expect(statSync(fresh).mode & 0o777).toBe(0o600);
      const existing = tmp.file("existing.jsonl");
      writeFileSync(existing, "old contents", { mode: 0o644 });
      chmodSync(existing, 0o644);
      expect((await cli("export", "--out", existing)).code).toBe(0);
      expect(statSync(existing).mode & 0o777).toBe(0o600);
      expect(readFileSync(existing, "utf8")).not.toContain("old contents");
    } finally {
      process.umask(umask);
    }
  });

  it("writes the SQLite database to a file, one JSON line per row between a header and a footer", async () => {
    await cli("enqueue", "q", "x");
    await cli("enqueue", "q", "y");
    const claimed = await withStore(async (s) => s.claimNext({ queues: ["q"], workerId: "w", leaseToken: "t", leaseExpiresAt: Date.now() + 1000, now: Date.now() }));
    expect(claimed).toBeDefined();
    const out = tmp.file("dump.jsonl");
    const res = await cli("export", "--out", out);
    expect(res.code).toBe(0);
    expect(res.stderr).toMatch(/^exported \d+ rows from .*: tenants 1, queues 0, group_limits 0, webhooks 0, api_tokens 0, system_tokens 0, schedules 0, batches 0, jobs 2, job_dependencies 0, job_events 3,/);
    expect(res.stderr).toContain("warning: 1 job was active (leased to a worker of the old database) when exported");
    const lines = readFileSync(out, "utf8").trim().split("\n").map((l) => JSON.parse(l));
    expect(lines[0]).toMatchObject({ format: "conveyor-export", formatVersion: 1, schemaVersion: MIGRATIONS.length, source: "sqlite" });
    expect(lines.filter((l) => l.t === "jobs")).toHaveLength(2);
    expect(lines.at(-1)).toMatchObject({ end: true, activeJobs: 1, tables: { jobs: { rows: 2, checksum: expect.stringMatching(/^[0-9a-f]{64}$/) } } });
  });

  it("refuses a missing file, and a PostgreSQL URL (export reads SQLite)", async () => {
    expect((await cli("export", "--out", tmp.file("x.jsonl"))).stderr).toContain(`no SQLite database at ${db}`);
    vi.stubEnv("CONVEYOR_DATABASE_URL", "postgres://localhost/x");
    const res = await main(["export"]).catch((e) => e);
    expect(res).toBe(1);
  });

  it("import refuses to run without a PostgreSQL URL", async () => {
    const res = await cli("import", tmp.file("x.jsonl"));
    expect(res).toMatchObject({ code: 1, stderr: expect.stringContaining("import writes to PostgreSQL: set CONVEYOR_DATABASE_URL") });
    expect((await cli("import")).stderr).toContain("import needs the export file (or - for stdin)");
  });
});

describe("enqueue", () => {
  it("enqueues a job and prints its id", async () => {
    const res = await cli("enqueue", "emails", "send", "--payload", '{"to":"a@example.test"}', "--priority", "3");
    expect(res.code).toBe(0);
    const [job] = await jobs();
    expect(res.stdout).toBe(`enqueued ${job!.id} (waiting)\n`);
    expect(job).toMatchObject({ queue: "emails", name: "send", payload: { to: "a@example.test" }, priority: 3 });
  });

  it("delays, de-duplicates, and prints JSON with --json", async () => {
    const first = await cli("enqueue", "q", "x", "--delay", "60000", "--unique", "k", "--json");
    expect(first.code).toBe(0);
    const job = JSON.parse(first.stdout);
    expect(job).toMatchObject({ queue: "q", name: "x", state: "delayed", uniqueKey: "k" });
    const again = JSON.parse((await cli("enqueue", "q", "x", "--unique", "k", "--json")).stdout);
    expect(again.id).toBe(job.id);
    expect(await jobs()).toHaveLength(1);
  });

  it("--traceparent keeps the caller's trace on the job; an invalid one is ignored", async () => {
    const tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const traced = JSON.parse((await cli("enqueue", "q", "x", "--traceparent", tp, "--json")).stdout);
    expect(traced.traceparent).toBe(tp);
    const invalid = await cli("enqueue", "q", "x", "--traceparent", "nope", "--json");
    expect(invalid.code).toBe(0);
    expect(JSON.parse(invalid.stdout).traceparent).toBeNull();
  });

  it("reports invalid input", async () => {
    const badJson = await cli("enqueue", "q", "x", "--payload", "{oops");
    expect(badJson.code).toBe(1);
    expect(badJson.stderr).toMatch(/^error: .*JSON/);
    const badName = await cli("enqueue", "q", "bad name");
    expect(badName).toMatchObject({ code: 1, stderr: "error: invalid job name\n" });
    expect(await jobs()).toEqual([]);
  });
});

describe("jobs, job, cancel, retry", () => {
  it("lists jobs as a table or JSON, with filters and a limit", async () => {
    await cli("enqueue", "a", "x");
    await cli("enqueue", "b", "y");
    const table = await cli("jobs");
    expect(table.code).toBe(0);
    const lines = table.stdout.trimEnd().split("\n");
    expect(lines[0]).toMatch(/^ID\s+QUEUE\s+NAME\s+STATE\s+ATTEMPTS\s+RUNAT\s+TAGS\s+LASTERROR$/);
    expect(lines).toHaveLength(3);
    expect(lines[1]).toMatch(/\bb\s+y\s+waiting\s+0\s+\d{4}-\d\d-\d\dT[\d:.]+Z\s+-\s+-$/);

    const json = JSON.parse((await cli("jobs", "--json", "--queue", "a")).stdout);
    expect(json.items.map((j: { queue: string }) => j.queue)).toEqual(["a"]);
    expect(JSON.parse((await cli("jobs", "--json", "--limit", "1")).stdout).items).toHaveLength(1);
    expect(JSON.parse((await cli("jobs", "--json", "--state", "dead")).stdout).items).toEqual([]);
    expect((await cli("jobs", "--queue", "none")).stdout).toBe("(none)\n");
  });

  it("enqueue --tags tags a job; jobs shows tags and filters by them (--tags, --tag-match) and by time, paging with --cursor", async () => {
    const made: string[] = [];
    for (let i = 0; i < 5; i++) {
      const res = await cli("enqueue", "q", "x", "--tags", i % 2 ? "customer:1,vip" : "customer:1", "--json");
      expect(res.code).toBe(0);
      made.push(JSON.parse(res.stdout).id);
    }
    // Split as the HTTP API splits ?tags=: nothing trimmed, so a space is part of a tag (and refused).
    expect(await cli("enqueue", "q", "x", "--tags", "customer:1, vip")).toMatchObject({ code: 1, stderr: 'error: invalid tag " vip": use A-Z a-z 0-9 _ . : -, starting with a letter or digit\n' });
    expect(JSON.parse((await cli("job", made[1]!, "--json")).stdout).job.tags).toEqual(["customer:1", "vip"]);
    await cli("enqueue", "q", "plain");
    const table = (await cli("jobs", "--tags", "vip")).stdout.trimEnd().split("\n");
    expect(table).toHaveLength(3);
    expect(table[1]).toMatch(/\bcustomer:1,vip\s+-$/);
    const list = async (...args: string[]) => JSON.parse((await cli("jobs", "--json", ...args)).stdout) as { items: Job[]; nextCursor: string | null };
    expect((await list("--tags", "customer:1,vip")).items.map((j) => j.id)).toEqual([made[3], made[1]]);
    expect((await list("--tags", "vip,nosuch", "--tag-match", "any")).items.map((j) => j.id)).toEqual([made[3], made[1]]);
    expect((await list("--created-from", "2000-01-01T00:00:00Z", "--created-before", "2001-01-01T00:00:00Z")).items).toEqual([]);
    expect((await list("--created-from", "2000-01-01T00:00:00Z")).items).toHaveLength(6);
    // Paging: the nextCursor of one page is the --cursor of the next.
    const seen: string[] = [];
    let page = await list("--tags", "customer:1", "--limit", "2");
    seen.push(...page.items.map((j) => j.id));
    while (page.nextCursor) {
      page = await list("--tags", "customer:1", "--limit", "2", "--cursor", page.nextCursor);
      seen.push(...page.items.map((j) => j.id));
    }
    expect(seen).toEqual([...made].reverse());
  });

  it("bulk preview counts and shows what a filter matches; bulk cancel|retry|delete acts on one batch, and says how to go on", async () => {
    for (let i = 0; i < 5; i++) await cli("enqueue", "q", "x", "--tags", "campaign:1");
    await cli("enqueue", "q", "other");
    const preview = await cli("bulk", "preview", "--tags", "campaign:1", "--action", "cancel", "--sample", "2");
    expect(preview.code).toBe(0);
    const lines = preview.stdout.trimEnd().split("\n");
    expect(lines[0]).toBe("5 jobs match");
    expect(lines[1]).toMatch(/^ID\s+QUEUE\s+NAME\s+STATE\s+CREATEDAT\s+TAGS$/);
    expect(lines).toHaveLength(4);
    expect(JSON.parse((await cli("bulk", "preview", "--job", "other", "--json")).stdout)).toMatchObject({ count: 1, more: false, cap: 10000 });
    const first = await cli("bulk", "cancel", "--tags", "campaign:1", "--limit", "3");
    expect(first.code).toBe(0);
    const cursor = /--cursor (\S+)/.exec(first.stdout)?.[1];
    expect(first.stdout).toBe(`cancel: 3 changed, 0 skipped\nmore may match: run it again with --cursor ${cursor}\n`);
    expect(await cli("bulk", "cancel", "--tags", "campaign:1", "--limit", "3", "--cursor", cursor!)).toMatchObject({ code: 0, stdout: "cancel: 2 changed, 0 skipped\n" });
    const retried = JSON.parse((await cli("bulk", "retry", "--tags", "campaign:1", "--json")).stdout);
    expect(retried).toMatchObject({ action: "retry", changed: 5, more: false });
    await cli("bulk", "cancel", "--tags", "campaign:1");
    expect(await cli("bulk", "delete", "--tags", "campaign:1", "--state", "cancelled")).toMatchObject({ code: 0, stdout: "delete: 5 changed, 0 skipped\n" });
    expect(JSON.parse((await cli("jobs", "--json")).stdout).items.map((j: Job) => j.name)).toEqual(["other"]);
    // The audit log names the CLI.
    const audit = (JSON.parse((await cli("audit", "--json")).stdout) as { action: string; actor: string; details: { changed: number } }[]).filter((e) => e.action.startsWith("jobs.bulk_"));
    expect(audit.map((e) => [e.action, e.actor, e.details.changed])).toEqual([
      ["jobs.bulk_delete", "cli", 5],
      ["jobs.bulk_cancel", "cli", 5],
      ["jobs.bulk_retry", "cli", 5],
      ["jobs.bulk_cancel", "cli", 2],
      ["jobs.bulk_cancel", "cli", 3],
    ]);
  });

  it("bulk refuses no filter without --all, and bad input, with a clear error", async () => {
    await cli("enqueue", "q", "x");
    expect(await cli("bulk", "cancel")).toMatchObject({ code: 1, stderr: expect.stringContaining("a bulk action needs a filter") });
    expect(await cli("bulk", "archive", "--queue", "q")).toMatchObject({ code: 1, stderr: expect.stringContaining('bulk takes preview, cancel, retry, delete; got "archive"') });
    expect(await cli("bulk", "preview", "--action", "archive")).toMatchObject({ code: 1, stderr: expect.stringContaining('--action must be one of cancel, retry, delete; got "archive"') });
    expect(await cli("bulk", "cancel", "--queue", "q", "--limit", "501")).toMatchObject({ code: 1, stderr: "error: limit must be a whole number from 1 to 500\n" });
    expect(await cli("bulk", "cancel", "--state", "sleeping")).toMatchObject({ code: 1, stderr: expect.stringContaining("--state must be one of") });
    expect(JSON.parse((await cli("jobs", "--json")).stdout).items[0].state).toBe("waiting");
    expect(await cli("bulk", "cancel", "--all")).toMatchObject({ code: 0, stdout: "cancel: 1 changed, 0 skipped\n" });
  });

  it("refuses bad tags and filters with a clear error", async () => {
    expect(await cli("enqueue", "q", "x", "--tags", "bad tag")).toMatchObject({ code: 1, stderr: expect.stringContaining('invalid tag "bad tag"') });
    expect(await cli("jobs", "--tag-match", "some", "--tags", "a")).toMatchObject({ code: 1, stderr: expect.stringContaining('--tag-match must be all or any; got "some"') });
    expect(await cli("jobs", "--created-from", "yesterday")).toMatchObject({ code: 1, stderr: "error: --created-from must be an ISO-8601 timestamp\n" });
    expect(await cli("jobs", "--tags", "a,b,c,d,e,f")).toMatchObject({ code: 1, stderr: "error: a tag filter can name at most 5 tags\n" });
    expect(JSON.parse((await cli("jobs", "--json")).stdout).items).toEqual([]);
  });

  // Regression (was KB-26): an unknown --state went straight to the query, so a typo such as
  // "--state daed" silently listed nothing.
  it("rejects an unknown --state, listing the valid ones", async () => {
    await cli("enqueue", "q", "x");
    for (const args of [["jobs", "--state", "daed"], ["jobs", "--state", "daed", "--json"], ["jobs", "--state", ""]]) {
      const res = await cli(...args);
      expect(res).toEqual({
        code: 1,
        stdout: "",
        stderr: `error: --state must be one of blocked, delayed, waiting, active, completed, dead, cancelled, expired; got "${args[2]}"\nrun \`conveyor --help\` for usage\n`,
      });
    }
    expect((await cli("jobs", "--state", "waiting", "--json")).code).toBe(0);
  });

  it("shows one job with its history", async () => {
    await cli("enqueue", "q", "x");
    const [job] = await jobs();
    const res = await cli("job", job!.id);
    expect(res.code).toBe(0);
    expect(res.stdout).toContain(`"id": "${job!.id}"`);
    expect(res.stdout).toMatch(/AT\s+TYPE\s+DATA\n\S+\s+enqueued\s+\{"state":"waiting"\}/);
    const json = JSON.parse((await cli("job", job!.id, "--json")).stdout);
    expect(json.job.id).toBe(job!.id);
    expect(json.events.map((e: { type: string }) => e.type)).toEqual(["enqueued"]);
    expect(await cli("job", "nope")).toMatchObject({ code: 1, stderr: "error: job nope not found\n" });
  });

  it("cancels and retries with --json", async () => {
    await cli("enqueue", "q", "x");
    const [job] = await jobs();
    expect(await cli("retry", job!.id, "--json")).toMatchObject({ code: 1, stderr: "error: only dead, cancelled or expired jobs can be retried (job is waiting)\n" });
    expect(JSON.parse((await cli("cancel", job!.id, "--json")).stdout)).toMatchObject({ id: job!.id, state: "cancelled" });
    expect(await cli("cancel", job!.id, "--json")).toMatchObject({ code: 1, stderr: `error: job ${job!.id} is already cancelled\n` });
    expect(JSON.parse((await cli("retry", job!.id, "--json")).stdout)).toMatchObject({ id: job!.id, state: "waiting" });
    expect(await cli("cancel", "nope", "--json")).toMatchObject({ code: 1, stderr: "error: job nope not found\n" });
  });

  // Regression (was KB-27): without --json, `cancel` and `retry` never called Conveyor: the
  // code was `print(json ? await conveyor.cancel(id) : "cancelled")`, so they printed success,
  // exited 0 and changed nothing, even with no id at all.
  it("cancel <id> cancels the job", async () => {
    await cli("enqueue", "q", "x");
    const [job] = await jobs();
    expect(await cli("cancel", job!.id)).toEqual({ code: 0, stdout: "cancelled\n", stderr: "" });
    expect((await jobs())[0]!.state).toBe("cancelled");
  });

  it("retry <id> requeues the job", async () => {
    await cli("enqueue", "q", "x");
    const [job] = await jobs();
    await withStore((s) => s.cancelJob(job!.id, Date.now()));
    expect((await jobs())[0]!.state).toBe("cancelled");
    expect(await cli("retry", job!.id)).toEqual({ code: 0, stdout: "requeued\n", stderr: "" });
    expect((await jobs())[0]).toMatchObject({ state: "waiting", attempts: 0 });
  });

  it.each([[[] as string[]], [["--json"]]])("cancel and retry exit 1 when nothing changed (extra args: %j)", async (extra) => {
    await cli("enqueue", "q", "x");
    const [job] = await jobs();
    const before = await jobs();
    for (const [args, stderr] of [
      [["cancel", "nope"], "error: job nope not found\n"],
      [["retry", "nope"], "error: job nope not found\n"],
      [["retry", job!.id], "error: only dead, cancelled or expired jobs can be retried (job is waiting)\n"],
    ] as const) {
      expect(await cli(...args, ...extra)).toEqual({ code: 1, stdout: "", stderr });
    }
    expect(await jobs()).toEqual(before);
    await cli("cancel", job!.id, ...extra);
    expect(await cli("cancel", job!.id, ...extra)).toEqual({ code: 1, stdout: "", stderr: `error: job ${job!.id} is already cancelled\n` });
  });

  it("cancel and retry without an id are usage errors", async () => {
    for (const cmd of ["cancel", "retry"]) {
      expect(await cli(cmd)).toEqual({ code: 1, stdout: "", stderr: "error: job id is required\nrun `conveyor --help` for usage\n" });
    }
  });
});

describe("queues", () => {
  it("lists queues with counts", async () => {
    await cli("enqueue", "emails", "send");
    await cli("queue-set", "emails", "--concurrency", "2");
    const res = await cli("queues");
    expect(res.code).toBe(0);
    const lines = res.stdout.trimEnd().split("\n");
    expect(lines[0]).toMatch(/^NAME\s+PAUSED\s+BLOCKED\s+WAITING\s+DELAYED\s+ACTIVE\s+COMPLETED\s+DEAD\s+CONCURRENCY$/);
    expect(lines[1]).toMatch(/^emails\s+false\s+0\s+1\s+0\s+0\s+0\s+0\s+2$/);
    expect(JSON.parse((await cli("queues", "--json")).stdout)[0]).toMatchObject({ name: "emails", counts: { waiting: 1 } });
  });

  it("pauses, resumes and changes settings", async () => {
    expect(await cli("pause", "q")).toMatchObject({ code: 0, stdout: "paused\n" });
    expect((await withStore((s) => s.getQueue("q")))?.paused).toBe(true);
    expect(await cli("resume", "q")).toMatchObject({ code: 0, stdout: "resumed\n" });
    const set = await cli("queue-set", "q", "--rate-max", "10", "--rate-interval", "1000", "--max-attempts", "5");
    expect(set.code).toBe(0);
    expect(JSON.parse(set.stdout)).toMatchObject({ name: "q", paused: false, rateLimitMax: 10, rateLimitIntervalMs: 1000, defaultMaxAttempts: 5 });
    expect(await cli("queue-set", "q", "--rate-max", "10", "--rate-interval", "0")).toMatchObject({
      code: 1,
      stderr: "error: rateLimitIntervalMs is required when rateLimitMax is set\n",
    });
  });

  it("lists and retries dead jobs", async () => {
    await withStore(async (s) => {
      await s.insertJob({
        id: "dead-1", queue: "q", name: "x", payload: null, state: "dead", priority: 0, attempts: 3, maxAttempts: 3, backoff: null,
        timeoutMs: 0, runAt: 0, expiresAt: null, expireAfterMs: null, createdAt: 0, updatedAt: 0, startedAt: 0, finishedAt: 1, workerId: null, leaseToken: null,
        leaseExpiresAt: null, progress: 0, result: null, lastError: "boom", uniqueKey: null, concurrencyKey: null, scheduleId: null,
        flowId: null, flowKey: null, terminatedBy: null, traceparent: null, batchId: null, tags: [],
      });
    });
    const list = await cli("dlq", "q");
    expect(list.code).toBe(0);
    expect(list.stdout).toMatch(/dead-1\s+x\s+3\s+\S+\s+boom/);
    expect(await cli("dlq", "q", "--retry")).toMatchObject({ code: 0, stdout: "retried 1 jobs\n" });
    expect((await jobs())[0]).toMatchObject({ state: "waiting", attempts: 0 });
  });
});

describe("schedules", () => {
  it("schedule-add --tags gives every job of the schedule those tags", async () => {
    const add = await cli("schedule-add", "nightly", "--queue", "q", "--job", "report", "--cron", "0 3 * * *", "--tags", "nightly,report", "--json");
    expect(add.code).toBe(0);
    expect(JSON.parse(add.stdout).tags).toEqual(["nightly", "report"]);
    const [s] = await withStore((st) => st.listSchedules());
    expect(s?.tags).toEqual(["nightly", "report"]);
    expect(await cli("schedule-add", "bad", "--queue", "q", "--job", "report", "--cron", "0 3 * * *", "--tags", "no good")).toMatchObject({ code: 1, stderr: expect.stringContaining('invalid tag "no good"') });
  });

  it("adds, lists and removes schedules", async () => {
    const add = await cli("schedule-add", "nightly", "--queue", "q", "--job", "report", "--cron", "0 3 * * *", "--tz", "Europe/London", "--payload", '{"a":1}', "--skip-overlap");
    expect(add.code).toBe(0);
    expect(add.stdout).toMatch(/^created [0-9a-f-]{36}; next run \d{4}-\d\d-\d\dT03:00:00\.000Z\n$/);
    const [s] = await withStore((st) => st.listSchedules());
    expect(s).toMatchObject({ name: "nightly", queue: "q", jobName: "report", timezone: "Europe/London", overlap: "skip", payload: { a: 1 } });

    const list = await cli("schedules");
    expect(list.stdout).toMatch(/nightly\s+0 3 \* \* \*\s+Europe\/London\s+q\s+report\s+true/);
    expect(JSON.parse((await cli("schedules", "--json")).stdout)).toHaveLength(1);

    expect(await cli("schedule-rm", s!.id)).toMatchObject({ code: 0, stdout: "removed\n" });
    expect(await cli("schedule-rm", s!.id)).toMatchObject({ code: 1, stderr: `error: schedule ${s!.id} not found\n` });
  });

  it("rejects a bad schedule", async () => {
    expect(await cli("schedule-add", "n", "--queue", "q", "--job", "j", "--cron", "0 0 30 2 *")).toMatchObject({
      code: 1,
      stderr: 'error: cron expression "0 0 30 2 *" never runs\n',
    });
    expect(await cli("schedule-add", "n", "--queue", "q", "--job", "j", "--cron", "* * * * *", "--tz", "Mars/Base")).toMatchObject({
      code: 1,
      stderr: "error: unknown timezone Mars/Base\n",
    });
  });
});

describe("tokens", () => {
  it("creates, lists and revokes tokens without ever listing secrets or hashes", async () => {
    const created = await cli("token-create", "ops", "--scopes", "jobs:read,admin");
    expect(created.code).toBe(0);
    const [, id, secret] = created.stdout.match(/^token (\S+)\nsecret (cvy_\S+)\n\(store the secret now; it is not shown again\)\n$/)!;
    const json = JSON.parse((await cli("token-create", "ci", "--scopes", "workers", "--json")).stdout);
    expect(json).toEqual({ id: expect.any(String), secret: expect.stringMatching(/^cvy_/), expiresAt: null });

    const list = await cli("tokens");
    expect(list.code).toBe(0);
    expect(list.stdout).toMatch(/ops\s+\["jobs:read","admin"\]/);
    expect(list.stdout).not.toContain(secret);
    const listed = JSON.parse((await cli("tokens", "--json")).stdout);
    expect(listed.map((t: { name: string }) => t.name)).toEqual(["ops", "ci"]);
    for (const t of listed) expect(t).not.toHaveProperty("hash");

    expect(await cli("token-revoke", id!)).toMatchObject({ code: 0, stdout: "revoked\n" });
    expect((await withStore((s) => s.listTokens()))[0]!.revokedAt).toEqual(expect.any(Number));
  });

  // Previously an unknown (or already revoked) id printed "revoked" and exited 0.
  it("reports revoking an unknown or already-revoked token as an error", async () => {
    expect(await cli("token-revoke", "nope")).toMatchObject({ code: 1, stdout: "", stderr: "error: token nope not found\n" });
    const { id } = JSON.parse((await cli("token-create", "ops", "--scopes", "admin", "--json")).stdout);
    await cli("token-revoke", id);
    expect(await cli("token-revoke", id)).toMatchObject({ code: 1, stderr: `error: token ${id} not found\n` });
  });

  it("rejects an unknown scope", async () => {
    expect(await cli("token-create", "ops", "--scopes", "root")).toMatchObject({ code: 1, stderr: "error: unknown scope root\n" });
  });

  it("creates a token that expires with --expires-in, and refuses a malformed duration", async () => {
    const before = Date.now();
    const made = await cli("token-create", "ci", "--scopes", "jobs:read", "--expires-in", "30d");
    expect(made.stdout).toMatch(/^token \S+\nsecret cvy_\S+\nexpires \d{4}-\d\d-\d\dT.*Z\n/);
    const [token] = await withStore((s) => s.listTokens());
    expect(token!.expiresAt).toBeGreaterThanOrEqual(before + 30 * 86_400_000);
    expect(token!.expiresAt).toBeLessThanOrEqual(Date.now() + 30 * 86_400_000);
    for (const bad of ["30", "1w", "1.5h", "d"]) {
      expect((await cli("token-create", "x", "--scopes", "admin", "--expires-in", bad)).stderr).toContain(`--expires-in must be a number followed by s, m, h or d (e.g. 30d), got "${bad}"`);
    }
  });

  it("rotates a token: a new secret with the same name and scopes; the old one works for --grace, then not", async () => {
    const { id } = JSON.parse((await cli("token-create", "ops", "--scopes", "jobs:read,workers", "--json")).stdout);
    const before = Date.now();
    const rotated = JSON.parse((await cli("token-rotate", id, "--grace", "1h", "--json")).stdout);
    expect(rotated).toMatchObject({ secret: expect.stringMatching(/^cvy_/), expiresAt: null, previous: { id } });
    expect(rotated.previous.expiresAt).toBeGreaterThanOrEqual(before + 3_600_000);
    const tokens = await withStore((s) => s.listTokens());
    expect(tokens.find((t) => t.id === rotated.id)).toMatchObject({ name: "ops", scopes: ["jobs:read", "workers"] });
    expect(tokens.find((t) => t.id === id)).toMatchObject({ replacedBy: rotated.id });
    // Rotated once only.
    expect(await cli("token-rotate", id)).toMatchObject({ code: 1, stderr: `error: token ${id} can't be rotated: it is revoked, expired or already rotated\n` });
    // Without --grace the old token stops at once.
    const plain = await cli("token-rotate", rotated.id);
    expect(plain.code).toBe(0);
    expect(plain.stdout).toMatch(new RegExp(`old token ${rotated.id} stops working at \\d{4}-`));
  });
});

describe("tenants and --tenant", () => {
  it("tenants create, list, suspend and resume", async () => {
    expect(await cli("tenants", "create", "acme", "--name", "Acme Inc.")).toMatchObject({ code: 0, stdout: "created tenant acme\n" });
    expect(await cli("tenants", "create", "acme")).toMatchObject({ code: 1, stderr: "error: tenant acme already exists\n" });
    expect((await cli("tenants", "create", "Not-Valid")).stderr).toContain('error: invalid tenant id "Not-Valid"');
    const listed = JSON.parse((await cli("tenants", "list", "--json")).stdout);
    expect(listed.map((t: { id: string; name: string; status: string }) => [t.id, t.name, t.status])).toEqual([
      ["acme", "Acme Inc.", "active"],
      ["default", "Default", "active"],
    ]);
    expect((await cli("tenants")).stdout).toMatch(/acme\s+Acme Inc\.\s+active/);
    expect(await cli("tenants", "suspend", "acme")).toMatchObject({ code: 0, stdout: "suspended tenant acme\n" });
    expect((await withStore(async (_s, root) => root.getTenant(tenantId("acme"))))!.status).toBe("suspended");
    expect(await cli("tenants", "resume", "acme")).toMatchObject({ code: 0, stdout: "resumed tenant acme\n" });
    expect(await cli("tenants", "suspend", "nobody")).toMatchObject({ code: 1, stderr: "error: tenant nobody not found\n" });
    expect(await cli("tenants", "rename", "acme")).toMatchObject({ code: 1 });
  });

  it("tenants quota sets limits (unlimited clears one), enqueue past one is refused, and tenants usage shows the counts", async () => {
    await cli("tenants", "create", "acme", "--max-jobs", "1");
    expect(await cli("tenants", "quota", "acme", "--max-schedules", "3", "--max-enqueue-rate", "100")).toMatchObject({
      code: 0,
      stdout: "tenant acme quotas: max jobs 1, max schedules 3, max webhooks unlimited, max tokens unlimited, max enqueue rate 100/min, max workers default, max labels per job default\n",
    });
    expect((await cli("enqueue", "q", "x", "--tenant", "acme")).code).toBe(0);
    expect(await cli("enqueue", "q", "x", "--tenant", "acme")).toMatchObject({ code: 1, stderr: "error: quota maxUnfinishedJobs (1) reached\n" });
    expect((await cli("tenants", "quota", "acme", "--max-jobs", "unlimited", "--json")).stdout).toContain('"maxUnfinishedJobs": null');
    expect((await cli("enqueue", "q", "x", "--tenant", "acme")).code).toBe(0);
    const usage = JSON.parse((await cli("tenants", "usage", "acme", "--json")).stdout);
    expect(usage).toMatchObject({ tenant: "acme", quotas: { maxUnfinishedJobs: null, maxSchedules: 3 }, usage: { unfinishedJobs: 2, enqueuesLastMinute: 2 } });
    expect((await cli("tenants", "usage", "acme")).stdout).toMatch(/unfinished jobs\s+2\s+unlimited/);
    expect(await cli("tenants", "quota", "acme")).toMatchObject({ code: 1 });
    expect((await cli("tenants", "quota", "acme", "--max-jobs", "-1")).code).toBe(1);
    expect(await cli("tenants", "quota", "nobody", "--max-jobs", "1")).toMatchObject({ code: 1, stderr: "error: tenant nobody not found\n" });
  });

  it("tenants log-caps shows and sets a tenant's own job log caps (default: back to the server's), audited, checked, recorded as tenant.log_caps", async () => {
    await cli("tenants", "create", "acme", "--job-bytes", "100000");
    expect(await cli("tenants", "log-caps", "acme")).toMatchObject({
      code: 0,
      stdout: "tenant acme job log caps (bytes): line 8192 (server's setting), attempt 1048576 (server's setting), job 100000, tenant 1073741824 (server's setting)\n",
    });
    expect((await cli("tenants", "log-caps", "acme", "--attempt-bytes", "50000", "--tenant-bytes", "9000000")).stdout).toBe(
      "tenant acme job log caps (bytes): line 8192 (server's setting), attempt 50000, job 100000, tenant 9000000\n",
    );
    const json = JSON.parse((await cli("tenants", "log-caps", "acme", "--job-bytes", "default", "--json")).stdout);
    expect(json).toEqual({
      tenant: "acme",
      jobLogCaps: { lineBytes: null, attemptBytes: 50_000, jobBytes: null, tenantBytes: 9_000_000 },
      server: { lineBytes: 8192, attemptBytes: 1_048_576, jobBytes: 4_194_304, tenantBytes: 1_073_741_824 },
    });
    // Refused, changing nothing.
    expect(await cli("tenants", "log-caps", "acme", "--line-bytes", "100")).toMatchObject({ code: 1, stderr: expect.stringContaining("jobLogCaps.lineBytes must be a whole number from 256 to 1048576") });
    expect(await cli("tenants", "log-caps", "acme", "--job-bytes", "40000")).toMatchObject({ code: 1, stderr: expect.stringContaining("jobLogCaps.attemptBytes (50000) must not be larger than jobLogCaps.jobBytes (40000)") });
    expect(await cli("tenants", "log-caps", "acme", "--attempt-bytes", "x")).toMatchObject({ code: 1, stderr: expect.stringContaining('--attempt-bytes must be an integer, got "x"') });
    expect(await cli("tenants", "log-caps", "nobody", "--job-bytes", "1000")).toMatchObject({ code: 1, stderr: "error: tenant nobody not found\n" });
    const entries = await withStore(async (_s, root) => (await root.listAudit({ tenantId: tenantId("acme"), action: "tenant.log_caps" })).items);
    expect(entries).toHaveLength(2);
    const events = await withStore(async (_s, root) => (await root.forTenant(tenantId("acme")).listEvents()).filter((e) => e.type === "tenant.log_caps"));
    expect(events.map((e) => (e.data as { caps: { jobBytes: number | null } }).caps.jobBytes)).toEqual([100_000, null]);
  });

  it("changes made from the CLI are audited as the CLI", async () => {
    await cli("tenants", "create", "acme");
    await cli("tenants", "quota", "acme", "--max-jobs", "5");
    await cli("pause", "q", "--tenant", "acme");
    const made = JSON.parse((await cli("tokens", "create", "ci", "--scopes", "workers", "--tenant", "acme", "--json")).stdout);
    const entries = await withStore(async (_s, root) => (await root.listAudit({ tenantId: tenantId("acme") })).items);
    expect(entries.map((e) => [e.actor, e.action, e.targetId]).reverse()).toEqual([
      [{ kind: "cli", tokenId: null }, "tenant.create", "acme"],
      [{ kind: "cli", tokenId: null }, "tenant.quota", "acme"],
      [{ kind: "cli", tokenId: null }, "queue.pause", "q"],
      [{ kind: "cli", tokenId: null }, "token.create", made.id],
    ]);
  });

  it("audit prints a tenant's log newest first (default: the default tenant), with --limit and --action, and no secrets", async () => {
    await cli("tenants", "create", "acme");
    const made = JSON.parse((await cli("tokens", "create", "ci", "--scopes", "workers", "--tenant", "acme", "--json")).stdout);
    await cli("pause", "q", "--tenant", "acme");
    await cli("resume", "q", "--tenant", "acme");
    await cli("pause", "mine"); // the default tenant's
    const all = JSON.parse((await cli("audit", "--tenant", "acme", "--json")).stdout);
    expect(all.map((e: { action: string; target: string; actor: string }) => [e.actor, e.action, e.target])).toEqual([
      ["cli", "queue.resume", "q"],
      ["cli", "queue.pause", "q"],
      ["cli", "token.create", made.id],
      ["cli", "tenant.create", "acme"],
    ]);
    expect(JSON.parse((await cli("audit", "--tenant", "acme", "--limit", "1", "--json")).stdout).map((e: { action: string }) => e.action)).toEqual(["queue.resume"]);
    expect(JSON.parse((await cli("audit", "--tenant", "acme", "--action", "queue.pause", "--json")).stdout).map((e: { target: string }) => e.target)).toEqual(["q"]);
    expect(JSON.parse((await cli("audit", "--json")).stdout).map((e: { target: string }) => e.target)).toEqual(["mine"]);
    const text = await cli("audit", "--tenant", "acme");
    expect(text.code).toBe(0);
    expect(text.stdout).toMatch(/id\s+at\s+actor\s+tokenId\s+action\s+target\s+requestId/i);
    expect(text.stdout).toContain("token.create");
    expect(text.stdout).not.toContain(made.secret);
    // A suspended tenant's log is still readable; an unknown tenant or action is an error.
    await cli("tenants", "suspend", "acme");
    expect((await cli("audit", "--tenant", "acme")).code).toBe(0);
    expect(await cli("audit", "--tenant", "nobody")).toMatchObject({ code: 1, stderr: "error: tenant nobody not found\n" });
    expect((await cli("audit", "--action", "job.delete")).stderr).toContain('--action must be one of token.create');
  });

  it("--tenant picks the tenant a command works in; without it, the default tenant, as before", async () => {
    await cli("tenants", "create", "acme");
    const mine = JSON.parse((await cli("enqueue", "q", "x", "--tenant", "acme", "--json")).stdout);
    const theirs = JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout);
    // (The CLI's JSON leaves tenantId out, as before tenants existed: the database says where they went.)
    expect(await withStore(async (_s, root) => [(await root.forTenant(tenantId("acme")).getJob(mine.id))?.tenantId, await root.forTenant(tenantId("acme")).getJob(theirs.id)])).toEqual(["acme", undefined]);
    expect(JSON.parse((await cli("jobs", "--tenant", "acme", "--json")).stdout).items.map((j: Job) => j.id)).toEqual([mine.id]);
    expect(JSON.parse((await cli("jobs", "--json")).stdout).items.map((j: Job) => j.id)).toEqual([theirs.id]);
    // Another tenant's job is not found, exactly like a missing one.
    expect(await cli("job", theirs.id, "--tenant", "acme")).toMatchObject({ code: 1, stderr: `error: job ${theirs.id} not found\n` });
    expect(await cli("cancel", theirs.id, "--tenant", "acme")).toMatchObject({ code: 1, stderr: `error: job ${theirs.id} not found\n` });
    expect(await cli("pause", "q", "--tenant", "acme")).toMatchObject({ code: 0 });
    expect(JSON.parse((await cli("queues", "--json")).stdout)[0]).toMatchObject({ name: "q", paused: false });
  });

  it("refuses --tenant for a tenant that doesn't exist, is suspended or is malformed, and where it doesn't apply", async () => {
    expect(await cli("jobs", "--tenant", "nobody")).toMatchObject({ code: 1, stderr: "error: tenant nobody does not exist\n" });
    await cli("tenants", "create", "acme");
    await cli("tenants", "suspend", "acme");
    expect(await cli("enqueue", "q", "x", "--tenant", "acme")).toMatchObject({ code: 1, stderr: "error: tenant acme is suspended\n" });
    expect((await cli("jobs", "--tenant", "Bad Id")).stderr).toContain('error: --tenant: invalid tenant id "Bad Id"');
    for (const args of [["migrate"], ["tenants", "list"], ["export"], ["serve"], ["tokens", "create", "x", "--system"]]) {
      const res = await cli(...args, "--tenant", "acme");
      expect(res.code).toBe(1);
      expect(res.stderr).toContain("--tenant doesn't apply to");
    }
    expect(await withStore((s) => s.listJobs({}))).toMatchObject({ items: [] });
  });

  it("tokens create --tenant makes a token of that tenant; tokens list and revoke work per tenant", async () => {
    await cli("tenants", "create", "acme");
    const made = await cli("tokens", "create", "ci", "--scopes", "workers", "--tenant", "acme");
    expect(made).toMatchObject({ code: 0, stdout: expect.stringMatching(/^token (\S+) \(tenant acme\)\nsecret cvy_\S+\n/) });
    const id = made.stdout.split(" ")[1]!;
    expect(JSON.parse((await cli("tokens", "list", "--tenant", "acme", "--json")).stdout).map((t: { id: string }) => t.id)).toEqual([id]);
    expect(JSON.parse((await cli("tokens", "--json")).stdout)).toEqual([]);
    // Not found from the default tenant, like a missing one.
    expect(await cli("tokens", "revoke", id)).toMatchObject({ code: 1, stderr: `error: token ${id} not found\n` });
    expect(await cli("tokens", "revoke", id, "--tenant", "acme")).toMatchObject({ code: 0, stdout: "revoked\n" });
    expect(await cli("tokens", "frobnicate")).toMatchObject({ code: 1 });
  });

  it("tokens create --system makes a system token (no scopes, no tenant), which tokens list --system shows", async () => {
    const made = await cli("tokens", "create", "ops", "--system", "--json");
    expect(made.code).toBe(0);
    const out = JSON.parse(made.stdout);
    expect(out).toEqual({ id: expect.any(String), kind: "system", secret: expect.stringMatching(/^cvys_/), expiresAt: null });
    const found = await withStore(async (_s, root) => root.findCredential(hashToken(out.secret)));
    expect(found).toMatchObject({ kind: "system", token: { id: out.id, name: "ops" } });
    expect(await cli("tokens", "create", "ops", "--system", "--scopes", "admin")).toMatchObject({ code: 1 });
    const listed = JSON.parse((await cli("tokens", "list", "--system", "--json")).stdout);
    expect(listed.map((t: { id: string }) => t.id)).toEqual([out.id]);
    for (const t of listed) expect(t).not.toHaveProperty("hash");
    expect(JSON.parse((await cli("tokens", "--json")).stdout)).toEqual([]);
    expect(await cli("tokens", "revoke", out.id, "--system")).toMatchObject({ code: 0, stdout: "revoked\n" });
    expect(await cli("enqueue", "q", "x", "--system")).toMatchObject({ code: 1, stderr: expect.stringContaining("--system only applies to tokens") });
  });
});

/** A complete job row for the CLI tests to insert directly. */
function makeCliJob(id: string, state: "completed" | "dead"): Job {
  return {
    tenantId: DEFAULT_TENANT, id, queue: "q", name: "x", payload: null, state, priority: 0, attempts: 1, maxAttempts: 1, backoff: null,
    timeoutMs: 0, runAt: 0, expiresAt: null, expireAfterMs: null, createdAt: 0, updatedAt: 0, startedAt: 0, finishedAt: 1, workerId: null, leaseToken: null,
    leaseExpiresAt: null, progress: 0, result: null, lastError: null, uniqueKey: null, concurrencyKey: null, scheduleId: null,
    flowId: null, flowKey: null, terminatedBy: null, traceparent: null, batchId: null, tags: [],
  };
}

describe("workers and labels", () => {
  const T0 = Date.UTC(2030, 0, 1);
  const registerWorker = (id: string, labels: string[] = []) => withStore(async (s) => (await s.registerWorker({ id, labels, queues: ["q"], name: `${id} box` }, T0)).worker);

  it("enqueue --label key=value sets the labels the job requires (repeatable); an invalid one is refused", async () => {
    const res = await cli("enqueue", "q", "render", "--label", "gpu=true", "--label", "region=eu", "--json");
    expect(res.code).toBe(0);
    const job = JSON.parse(res.stdout) as Job;
    expect(job.requiredLabels).toEqual(["gpu=true", "region=eu"]);
    const bad = await cli("enqueue", "q", "render", "--label", "GPU=yes");
    expect(bad.code).toBe(1);
    expect(bad.stderr).toMatch(/invalid label "GPU=yes" in requiredLabels/);
    expect(await jobs()).toHaveLength(1);
  });

  it("workers lists the registered workers, with --state and --label filters", async () => {
    await registerWorker("w-a", ["gpu=true"]);
    await registerWorker("w-b");
    const res = await cli("workers");
    expect(res.code).toBe(0);
    expect(res.stdout).toMatch(/^ID\s+STATE\s+NAME\s+LABELS\s+QUEUES\s+LASTHEARTBEATAT\s+DRAINDEADLINE\n/);
    expect(res.stdout).toContain("w-a  active  w-a box");
    expect(res.stdout).toContain("w-b  active  w-b box");
    const labelled = JSON.parse((await cli("workers", "--label", "gpu=true", "--json")).stdout);
    expect(labelled.items.map((w: { id: string }) => w.id)).toEqual(["w-a"]);
    expect((await cli("workers", "--state", "draining")).stdout.trim()).toBe("(none)");
    expect((await cli("workers", "--state", "asleep")).stderr).toContain("state must be one of active, draining, stale, left");
  });

  it("worker-show prints a worker and the jobs it is running", async () => {
    await registerWorker("w-a");
    await cli("enqueue", "q", "x");
    const claimed = await withStore(async (s) => (await s.claimNext({ queues: ["q"], workerId: "w-a", leaseToken: "t", leaseExpiresAt: Date.now() + 60_000, now: Date.now() }))!.job);
    const res = await cli("worker-show", "w-a");
    expect(res.code).toBe(0);
    expect(res.stdout).toContain('"id": "w-a"');
    expect(res.stdout).toContain('"state": "active"');
    expect(res.stdout).toContain(claimed.id);
    expect(JSON.parse((await cli("worker-show", "w-a", "--json")).stdout)).toMatchObject({ worker: { id: "w-a" }, running: [{ id: claimed.id }] });
    const missing = await cli("worker-show", "nobody");
    expect(missing.code).toBe(1);
    expect(missing.stderr).toContain("worker nobody not found");
  });

  it("worker-drain drains a worker (deadline from --timeout, or CONVEYOR_DRAIN_TIMEOUT_MS)", async () => {
    await registerWorker("w-a");
    await registerWorker("w-b");
    const res = await cli("worker-drain", "w-a", "--timeout", "5000");
    expect(res.code).toBe(0);
    expect(res.stdout).toMatch(/^draining; jobs still running at \d{4}-\d\d-\d\dT.* are handed over\n$/);
    vi.stubEnv("CONVEYOR_DRAIN_TIMEOUT_MS", "120000");
    const json = JSON.parse((await cli("worker-drain", "w-b", "--json")).stdout);
    expect(json.drainDeadline - json.stateChangedAt).toBe(120_000);
    expect(await withStore((s) => s.listWorkers())).toMatchObject([{ id: "w-a", state: "draining" }, { id: "w-b", state: "draining" }]);
    expect((await cli("worker-drain", "nobody")).stderr).toContain("worker nobody not found");
  });

  it("worker-resume puts a draining worker back in service; a left one must register again", async () => {
    await registerWorker("w-a");
    await cli("worker-drain", "w-a");
    const res = await cli("worker-resume", "w-a");
    expect(res).toMatchObject({ code: 0, stdout: "resumed\n" });
    expect((await withStore((s) => s.getWorker("w-a")))?.state).toBe("active");
    await withStore(async (s) => {
      await s.drainWorker("w-a", T0 + 1, { deadline: T0 + 2 });
      await s.sweepWorkers({ now: T0 + 3, timeoutMs: 60_000, limit: 10 });
    });
    const refused = await cli("worker-resume", "w-a");
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain("worker w-a has left and can't be resumed: it must register again");
  });

  it("plain errors: an unknown worker, one that has left, a bad label (a worker with one doesn't start)", async () => {
    for (const cmd of ["worker-show", "worker-drain", "worker-resume"]) {
      expect(await cli(cmd, "nobody")).toEqual({ code: 1, stdout: "", stderr: "error: worker nobody not found\n" });
    }
    await registerWorker("w-a");
    await withStore(async (s) => {
      await s.drainWorker("w-a", T0 + 1, { deadline: T0 + 2 });
      await s.sweepWorkers({ now: T0 + 3, timeoutMs: 60_000, limit: 10 });
    });
    expect(await cli("worker-drain", "w-a")).toEqual({ code: 1, stdout: "", stderr: "error: worker w-a has left and can't be drained: it must register again\n" });
    const rule = "use 1-63 lower case letters, digits and _ . : = - (starting with a letter or digit)";
    expect(await cli("workers", "--label", "GPU")).toEqual({ code: 1, stdout: "", stderr: `error: invalid label "GPU": ${rule}\n` });
    expect((await cli("workers", "--label", "gpu", "--label", "arm")).stderr).toBe("error: workers takes one --label\nrun `conveyor --help` for usage\n");
    expect((await cli("enqueue", "q", "x", "--label", "gpu", "--label", "bad label")).stderr).toBe(`error: invalid label "bad label" in requiredLabels: ${rule}\n`);
    const handlers = fileURLToPath(new URL("../fixtures/cli-handlers.mjs", import.meta.url));
    const running = cli("worker", "--handlers", handlers, "--queues", "q", "--label", "Region=EU");
    const settled = await Promise.race([running, new Promise((r) => setTimeout(() => r("still running"), 2000))]);
    if (settled === "still running") {
      process.emit("SIGINT");
      await running;
    }
    expect(settled).toEqual({ code: 1, stdout: "", stderr: `error: invalid label "Region=EU" in labels: ${rule}\n` });
    expect((await withStore((s) => s.listWorkers())).map((w) => w.id)).toEqual(["w-a"]);
  });

  it("workers --label and unroutable gather a full page across the bounded scans (over a thousand workers without the label)", async () => {
    await withStore(async (_s, root) => {
      root.db.exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2500)
        INSERT INTO workers (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id)
        SELECT 'old-' || substr('0000' || i, -4), '[]', '["q"]', 'left', 0, 0, 0, 'default' FROM n`);
    });
    await registerWorker("w-gpu-1", ["gpu"]);
    await registerWorker("w-gpu-2", ["gpu"]);
    const res = JSON.parse((await cli("workers", "--label", "gpu", "--json")).stdout);
    expect(res).toEqual({ items: [expect.objectContaining({ id: "w-gpu-1" }), expect.objectContaining({ id: "w-gpu-2" })], nextCursor: null });
    expect(JSON.parse((await cli("workers", "--label", "gpu", "--limit", "1", "--json")).stdout).items.map((w: { id: string }) => w.id)).toEqual(["w-gpu-1"]);
  });

  it("import's notes about workers: none imported, labelled waiting jobs unroutable until workers register, a retention that differs", () => {
    const report = (labelledWaitingJobs: number, workerRetentionMs?: number) =>
      ({ header: workerRetentionMs === undefined ? {} : { settings: { workerRetentionMs } }, labelledWaitingJobs }) as unknown as ImportReport;
    const none = "workers are not imported (they are processes of the old database): start the workers against the new one and they register there";
    expect(workerNotes(report(0), 1_000)).toEqual([none]);
    expect(workerNotes(report(1, 1_000), 1_000)).toEqual([`${none}. Until a worker with their labels registers, 1 waiting job requires labels no worker offers (conveyor unroutable lists them)`]);
    expect(workerNotes(report(3, 0), 5_000)).toEqual([
      `${none}. Until a worker with their labels registers, 3 waiting jobs require labels no worker offers (conveyor unroutable lists them)`,
      "the old deployment kept stale and left workers forever, this one for 5000 ms: set CONVEYOR_WORKER_RETENTION_MS to keep the old setting",
    ]);
  });

  it("unroutable lists waiting jobs whose labels no active worker has", async () => {
    await registerWorker("w-gpu", ["gpu"]);
    await cli("enqueue", "q", "ok", "--label", "gpu");
    await cli("enqueue", "q", "stuck", "--label", "arm");
    const res = await cli("unroutable");
    expect(res.code).toBe(0);
    expect(res.stdout).toMatch(/^ID\s+QUEUE\s+NAME\s+REQUIREDLABELS\s+RUNAT\n/);
    expect(res.stdout).toContain('stuck  ["arm"]');
    expect(res.stdout).not.toContain(" ok ");
    expect(JSON.parse((await cli("unroutable", "--json")).stdout).items.map((j: Job) => j.name)).toEqual(["stuck"]);
  });
});

describe("worker quotas and audit", () => {
  it("tenants quota --max-workers and --max-labels-per-job (a number, or default); over the limit is a quota error; tenants usage shows the workers", async () => {
    await cli("tenants", "create", "acme", "--max-workers", "1", "--max-labels-per-job", "1");
    await withStore(async (_s, root) => void (await root.forTenant(tenantId("acme")).registerWorker({ id: "w1", labels: [], queues: ["q"] }, Date.now())));
    const over = await cli("enqueue", "q", "x", "--tenant", "acme", "--label", "a", "--label", "b");
    expect(over.code).toBe(1);
    expect(over.stderr).toBe("error: quota maxLabelsPerJob (1) reached\n");
    expect((await cli("enqueue", "q", "x", "--tenant", "acme", "--label", "a")).code).toBe(0);
    const usage = await cli("tenants", "usage", "acme");
    expect(usage.stdout).toMatch(/workers \(active or draining\)\s+1\s+1\n/);
    expect(usage.stdout).toContain("stale and left workers are kept 604800000 ms (CONVEYOR_WORKER_RETENTION_MS)\n");
    const set = await cli("tenants", "quota", "acme", "--max-workers", "default", "--max-labels-per-job", "4");
    expect(set.stdout).toContain("max workers default, max labels per job 4");
    expect((await cli("tenants", "usage", "acme")).stdout).toMatch(/workers \(active or draining\)\s+1\s+unlimited \(default\)\n/);
    const refused = await cli("tenants", "quota", "acme", "--max-workers", "unlimited");
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain("--max-workers takes a number, or default (the deployment's CONVEYOR_MAX_WORKERS)");
    expect((await cli("tenants", "quota", "acme", "--max-labels-per-job", "33")).stderr).toContain("maxLabelsPerJob must be at most 32");
    expect(JSON.parse((await cli("tenants", "usage", "acme", "--json")).stdout)).toMatchObject({ quotas: { maxWorkers: null, maxLabelsPerJob: 4 }, usage: { workers: 1 } });
  });

  it("worker-drain and worker-resume are audited as the CLI", async () => {
    await withStore(async (s) => void (await s.registerWorker({ id: "w1", labels: [], queues: ["q"] }, Date.now())));
    await cli("worker-drain", "w1");
    await cli("worker-resume", "w1");
    const entries = await withStore(async (s) => (await s.listAudit({ limit: 10 })).items.filter((e) => e.action.startsWith("worker.")));
    expect(entries.map((e) => [e.action, e.targetId, e.actor])).toEqual([
      ["worker.resume", "w1", { kind: "cli", tokenId: null }],
      ["worker.drain", "w1", { kind: "cli", tokenId: null }],
    ]);
  });
});

describe("dependencies and flows", () => {
  const writeFlow = async (body: unknown, name = "flow.json") => {
    const path = tmp.file(name);
    (await import("node:fs")).writeFileSync(path, typeof body === "string" ? body : JSON.stringify(body));
    return path;
  };

  it("enqueue --depends-on creates a blocked job, with --on-failure for every dependency", async () => {
    const parent = JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout);
    const other = JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout);
    const res = await cli("enqueue", "q", "child", "--depends-on", `${parent.id}, ${other.id}`, "--on-failure", "continue");
    expect(res).toMatchObject({ code: 0, stdout: expect.stringMatching(/^enqueued \S+ \(blocked\)\n$/) });
    const id = res.stdout.split(" ")[1]!;
    expect(await withStore((s) => s.listDependencies(id))).toEqual(
      [parent.id, other.id].sort().map((jobId) => ({ jobId, onFailure: "continue" })),
    );
  });

  it("enqueue --depends-on rejects unknown jobs and policies, storing nothing", async () => {
    expect(await cli("enqueue", "q", "x", "--depends-on", "nope")).toMatchObject({ code: 1, stderr: "error: dependency nope not found\n" });
    expect(await cli("enqueue", "q", "x", "--depends-on", "nope", "--on-failure", "maybe")).toMatchObject({
      code: 1,
      stderr: "error: onFailure must be one of fail, ignore, continue\n",
    });
    expect(await jobs()).toEqual([]);
  });

  it("flow-submit submits a flow file and prints its jobs; flow shows it; flow-cancel cancels it", async () => {
    const file = await writeFlow({ jobs: [{ key: "b", queue: "q", name: "x", dependsOn: ["a"] }, { key: "a", queue: "q", name: "x" }] });
    const submitted = await cli("flow-submit", file);
    expect(submitted.code).toBe(0);
    const [header, columns, first, second] = submitted.stdout.trimEnd().split("\n");
    const flowId = header!.match(/^flow (\S+) \(running\)$/)![1]!;
    expect(columns).toMatch(/^KEY\s+ID\s+QUEUE\s+NAME\s+STATE\s+DEPENDSON$/);
    expect(first).toMatch(/^a\s+\S+\s+q\s+x\s+waiting\s+-$/);
    expect(second).toMatch(/^b\s+\S+\s+q\s+x\s+blocked\s+a$/);

    expect((await cli("flow", flowId)).stdout).toBe(submitted.stdout);
    expect(JSON.parse((await cli("flow", flowId, "--json")).stdout)).toMatchObject({ id: flowId, status: "running", counts: { waiting: 1, blocked: 1 } });

    expect(await cli("flow-cancel", flowId)).toMatchObject({ code: 0, stdout: "cancelled 2 jobs\n" });
    expect(await cli("flow-cancel", flowId)).toMatchObject({ code: 1, stderr: `error: flow ${flowId} has already finished\n` });
    expect(JSON.parse((await cli("flow", flowId, "--json")).stdout).status).toBe("cancelled");
  });

  it("flow-submit accepts a bare array of jobs; flow-cancel says 1 job, or prints the flow with --json", async () => {
    const flow = JSON.parse((await cli("flow-submit", await writeFlow([{ key: "only", queue: "q", name: "x" }]), "--json")).stdout);
    expect(flow).toMatchObject({ status: "running", jobs: [{ flowKey: "only", state: "waiting" }] });
    expect((await cli("flow-cancel", flow.id)).stdout).toBe("cancelled 1 job\n");
    const second = JSON.parse((await cli("flow-submit", await writeFlow([{ key: "only", queue: "q", name: "x" }], "two.json"), "--json")).stdout);
    expect(JSON.parse((await cli("flow-cancel", second.id, "--json")).stdout)).toMatchObject({ id: second.id, status: "cancelled" });
  });

  it("shows dependencies on jobs outside the flow by id", async () => {
    const outside = JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout);
    const res = await cli("flow-submit", await writeFlow({ jobs: [{ key: "a", queue: "q", name: "x", dependsOn: [{ jobId: outside.id }] }] }));
    expect(res.stdout.trimEnd().split("\n")[2]).toMatch(new RegExp(`^a\\s+\\S+\\s+q\\s+x\\s+blocked\\s+${outside.id}$`));
  });

  it.each<[string, () => Promise<string[]>, RegExp]>([
    ["no file", async () => ["flow-submit"], /^error: flow file is required\n/],
    ["a missing file", async () => ["flow-submit", tmp.file("missing.json")], /^error: could not read flow from .*missing\.json: ENOENT/],
    ["invalid JSON", async () => ["flow-submit", await writeFlow("{nope")], /^error: could not read flow from .*flow\.json: /],
    ["a cycle", async () => ["flow-submit", await writeFlow({ jobs: [{ key: "a", queue: "q", name: "x", dependsOn: ["b"] }, { key: "b", queue: "q", name: "x", dependsOn: ["a"] }] })], /^error: flow has a dependency cycle: a -> b -> a\n$/],
    ["an unknown flow", async () => ["flow", "nope"], /^error: flow nope not found\n$/],
    ["no flow id", async () => ["flow"], /^error: flow id is required\n/],
    ["cancelling an unknown flow", async () => ["flow-cancel", "nope"], /^error: flow nope not found\n$/],
  ])("exits 1 for %s, storing nothing", async (_label, args, stderr) => {
    const res = await cli(...(await args()));
    expect(res.code).toBe(1);
    expect(res.stderr).toMatch(stderr);
    expect(await jobs()).toEqual([]);
  });

  it("retry and dlq --retry refuse a dead job whose dependency was deleted", async () => {
    const ids = await withStore(async (s, root) => {
      const parent = makeCliJob("parent", "completed");
      const child = makeCliJob("child", "dead");
      await s.insertJob(parent);
      await s.insertJobs([child], [], [{ childId: child.id, parentId: parent.id, onFailure: "fail" }]);
      root.db.prepare("DELETE FROM jobs WHERE id = ?").run(parent.id);
      return { parent: parent.id, child: child.id };
    });
    const message = `job ${ids.child} can't be retried: its dependency ${ids.parent} no longer exists`;
    expect(await cli("retry", ids.child)).toMatchObject({ code: 1, stderr: `error: ${message}\n` });
    expect(await cli("dlq", "q", "--retry")).toMatchObject({ code: 0, stdout: `retried 0 jobs\nskipped ${ids.child}: ${message}\n` });
    expect(JSON.parse((await cli("dlq", "q", "--retry", "--json")).stdout)).toEqual({ retried: 0, skipped: [{ jobId: ids.child, error: message }] });
  });

  it("the help lists the flow commands and options", async () => {
    const help = (await cli("--help")).stdout;
    for (const text of ["flow-submit <file.json>", "flow <id>", "flow-cancel <id>", "--depends-on id,id", "--on-failure fail|ignore|continue"]) {
      expect(help).toContain(text);
    }
  });
});

describe("deadlines", () => {
  const FUTURE = "2099-01-31T12:00:00Z";
  const expiredJob = (id: string, expiresAt: number): Job => ({ ...makeCliJob(id, "dead"), state: "expired", attempts: 0, expiresAt });

  it("enqueue --expire-after: a duration (0: none); a job without a deadline prints no deadline fields", async () => {
    const job = JSON.parse((await cli("enqueue", "q", "x", "--expire-after", "30m", "--json")).stdout);
    expect(job).toMatchObject({ state: "waiting", expireAfterMs: 1_800_000, expiresAt: job.createdAt + 1_800_000 });
    const plain = JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout);
    const off = JSON.parse((await cli("enqueue", "q", "x", "--expire-after", "0", "--json")).stdout);
    for (const j of [plain, off]) {
      expect(j).not.toHaveProperty("expiresAt");
      expect(j).not.toHaveProperty("expireAfterMs");
    }
    expect(await cli("enqueue", "q", "x", "--expire-after", "10")).toEqual({
      code: 1,
      stdout: "",
      stderr: 'error: --expire-after must be a number followed by s, m, h or d (e.g. 30d), got "10"\nrun `conveyor --help` for usage\n',
    });
  });

  it("enqueue --expires-at: an ISO time", async () => {
    const res = await cli("enqueue", "q", "x", "--expires-at", FUTURE);
    expect(res).toMatchObject({ code: 0, stdout: expect.stringMatching(/^enqueued \S+ \(waiting\)\n$/) });
    expect((await jobs())[0]).toMatchObject({ expiresAt: Date.parse(FUTURE), expireAfterMs: null });
  });

  it("both options, a deadline in the past, or one that isn't a time: a clear error, and nothing stored", async () => {
    const usage = "\nrun `conveyor --help` for usage\n";
    for (const [args, message] of [
      [["--expire-after", "5m", "--expires-at", FUTURE], "error: give --expire-after or --expires-at, not both"],
      [["--expires-at", "2020-01-01T00:00:00Z"], "error: --expires-at must be in the future, got 2020-01-01T00:00:00.000Z"],
      [["--expires-at", "soon"], 'error: --expires-at must be an ISO-8601 time (e.g. 2030-01-31T12:00:00Z), got "soon"'],
    ] as const) {
      expect(await cli("enqueue", "q", "x", ...args)).toEqual({ code: 1, stdout: "", stderr: message + usage });
    }
    expect(await jobs()).toEqual([]);
  });

  it("retry --expires-at / --expire-after: a new deadline for an expired job (needed once its own has passed)", async () => {
    await withStore(async (s) => void (await s.insertJob(expiredJob("late", 1_000))));
    expect(await cli("retry", "late")).toEqual({
      code: 1,
      stdout: "",
      stderr: `error: job late can't be retried: its deadline (${new Date(1_000).toISOString()}) has passed; give a new --expire-after or --expires-at with the retry\n`,
    });
    expect(JSON.parse((await cli("retry", "late", "--expires-at", FUTURE, "--json")).stdout)).toMatchObject({ state: "waiting", attempts: 0, expiresAt: Date.parse(FUTURE) });
    await cli("cancel", "late");
    const again = JSON.parse((await cli("retry", "late", "--expire-after", "5m", "--json")).stdout);
    expect(again).toMatchObject({ state: "waiting", expireAfterMs: 300_000 });
    expect(again.expiresAt - again.updatedAt).toBe(300_000);
    expect(await cli("retry", "late", "--expire-after", "5m", "--expires-at", FUTURE)).toMatchObject({ code: 1, stderr: expect.stringContaining("give --expire-after or --expires-at, not both") });
  });

  it("plain errors: a deadline before the run time, one too far, a missing job; and --help lists every deadline option", async () => {
    const soon = new Date(Date.now() + 60_000).toISOString();
    expect((await cli("enqueue", "q", "x", "--delay", "3600000", "--expires-at", soon)).stderr).toBe("error: --expires-at must be later than now and than the job's run time\n");
    for (const [args, message] of [
      [["enqueue", "q", "x", "--expire-after", "40000d"], 'error: --expire-after must be at most 36525d (100 years), got "40000d"'],
      [["queue-set", "q", "--default-expire-after", "40000d"], 'error: --default-expire-after must be at most 36525d (100 years), got "40000d"'],
    ] as const) {
      expect(await cli(...args)).toEqual({ code: 1, stdout: "", stderr: `${message}\nrun \`conveyor --help\` for usage\n` });
    }
    expect(await cli("retry", "nope", "--expire-after", "5m")).toEqual({ code: 1, stdout: "", stderr: "error: job nope not found\n" });
    expect(await jobs()).toEqual([]);
    const help = (await cli("--help")).stdout;
    for (const line of ["[--expire-after duration | --expires-at time]", "retry <id> [--expire-after duration | --expires-at time]", "[--default-expire-after duration]", "cancelled or expired"]) expect(help).toContain(line);
  });

  it("jobs --state expired lists the expired jobs", async () => {
    await withStore(async (s) => {
      await s.insertJob(expiredJob("late", 1_000));
      await s.insertJob({ ...makeCliJob("done", "completed"), state: "completed" });
    });
    expect(JSON.parse((await cli("jobs", "--state", "expired", "--json")).stdout).items.map((j: Job) => [j.id, j.state])).toEqual([["late", "expired"]]);
    expect((await cli("jobs", "--state", "expired")).stdout).toMatch(/^ID\s+QUEUE\s+NAME\s+STATE.*\nlate\s+q\s+x\s+expired/);
  });

  it("audits a new default deadline and a retry's new deadline as the CLI, with the old and new values", async () => {
    await withStore(async (s) => void (await s.insertJob(expiredJob("late", 1_000))));
    await cli("queue-set", "q", "--default-expire-after", "10m");
    await cli("queue-set", "q", "--default-expire-after", "10m"); // unchanged: an update that changed nothing
    await cli("retry", "late", "--expires-at", FUTURE);
    const audit = await withStore(async (s) => (await s.listAudit({ limit: 10 })).items.map((e) => [e.action, e.targetId, e.actor.kind, e.changes ?? e.details]).reverse());
    expect(audit).toEqual([
      ["queue.update", "q", "cli", { defaultExpireAfterMs: { from: 0, to: 600_000 } }],
      ["queue.update", "q", "cli", null],
      ["job.deadline", "late", "cli", { from: { expireAfterMs: null, expiresAt: 1_000 }, to: { expireAfterMs: null, expiresAt: Date.parse(FUTURE) } }],
    ]);
  });

  it("queue-set --default-expire-after sets the queue's default; 0 clears it, and the queue prints as before", async () => {
    const set = JSON.parse((await cli("queue-set", "q", "--default-expire-after", "10m", "--json")).stdout);
    expect(set).toMatchObject({ name: "q", defaultExpireAfterMs: 600_000 });
    expect(JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout)).toMatchObject({ expireAfterMs: 600_000 });
    const cleared = JSON.parse((await cli("queue-set", "q", "--default-expire-after", "0", "--json")).stdout);
    expect(cleared).not.toHaveProperty("defaultExpireAfterMs");
    expect(JSON.parse((await cli("queues", "--json")).stdout)[0]).not.toHaveProperty("defaultExpireAfterMs");
    expect(JSON.parse((await cli("enqueue", "q", "x", "--json")).stdout)).not.toHaveProperty("expireAfterMs");
  });
});

describe("concurrency groups", () => {
  it("enqueue --concurrency-key gives a job its key; jobs --concurrency-key lists a group's jobs", async () => {
    expect((await cli("enqueue", "q", "x", "--concurrency-key", "customer:1")).code).toBe(0);
    await cli("enqueue", "q", "x", "--concurrency-key", "customer:2");
    await cli("enqueue", "q", "x");
    expect((await jobs()).map((j) => j.concurrencyKey).sort()).toEqual(["customer:1", "customer:2", null].sort());
    const listed = JSON.parse((await cli("jobs", "--concurrency-key", "customer:1", "--json")).stdout);
    expect(listed.items.map((j: { concurrencyKey: string }) => j.concurrencyKey)).toEqual(["customer:1"]);
    expect(await cli("enqueue", "q", "x", "--concurrency-key", "")).toMatchObject({ code: 1, stderr: "error: concurrencyKey must be 1-256 characters\n" });
  });

  it("schedule-add --concurrency-key gives the schedule's jobs the key", async () => {
    const res = await cli("schedule-add", "nightly", "--queue", "q", "--job", "x", "--cron", "0 3 * * *", "--concurrency-key", "api:stripe", "--json");
    expect(JSON.parse(res.stdout)).toMatchObject({ name: "nightly", concurrencyKey: "api:stripe" });
  });

  it("group-limit-set, group-limit, group-limits and group-limit-rm; each change is in the audit log with its values", async () => {
    expect(await cli("group-limit-set", "emails", "customer:1", "2")).toMatchObject({ code: 0, stdout: 'emails "customer:1": limit 2 (at most 2 at once)\n' });
    await cli("group-limit-set", "emails", "customer:1", "5");
    await cli("group-limit-set", "other", "a", "1");
    const shown = JSON.parse((await cli("group-limit", "emails", "customer:1", "--json")).stdout);
    expect(shown).toMatchObject({ queue: "emails", concurrencyKey: "customer:1", limit: 5 });
    const table = (await cli("group-limits")).stdout.trimEnd().split("\n");
    expect(table[0]).toMatch(/^QUEUE\s+CONCURRENCYKEY\s+LIMIT\s+UPDATEDAT$/);
    expect(table.slice(1).map((l) => l.split(/\s+/).slice(0, 3).join(" "))).toEqual(["emails customer:1 5", "other a 1"]);
    expect(JSON.parse((await cli("group-limits", "--queue", "other", "--json")).stdout).items).toMatchObject([{ queue: "other", concurrencyKey: "a" }]);
    // Paged: the next page from the cursor the first one names.
    const first = JSON.parse((await cli("group-limits", "--limit", "1", "--json")).stdout);
    const second = JSON.parse((await cli("group-limits", "--limit", "1", "--cursor", first.nextCursor, "--json")).stdout);
    expect(second.items).toMatchObject([{ queue: "other", concurrencyKey: "a" }]);
    expect(await cli("group-limit-rm", "emails", "customer:1")).toMatchObject({ code: 0, stdout: "removed\n" });
    expect(await cli("group-limit", "emails", "customer:1")).toMatchObject({ code: 1, stderr: 'error: queue emails has no limit for concurrency key "customer:1"\n' });
    expect(await cli("group-limit-rm", "emails", "customer:1")).toMatchObject({ code: 1 });
    // The audit log shows who, and the values before and after.
    const audit = (await cli("audit")).stdout.trimEnd().split("\n");
    expect(audit[0]).toMatch(/REQUESTID\s+DETAILS$/);
    expect(audit.filter((l) => l.includes("group_limit."))).toEqual([
      expect.stringMatching(/cli .*group_limit\.delete\s+emails\s+.*"customer:1": limit 5 -> none$/),
      expect.stringMatching(/group_limit\.set\s+other\s+.*"a": limit none -> 1$/),
      expect.stringMatching(/group_limit\.set\s+emails\s+.*"customer:1": limit 2 -> 5$/),
      expect.stringMatching(/group_limit\.set\s+emails\s+.*"customer:1": limit none -> 2$/),
    ]);
    const auditJson = JSON.parse((await cli("audit", "--json", "--action", "group_limit.delete")).stdout);
    expect(auditJson).toMatchObject([{ action: "group_limit.delete", target: "emails", details: { concurrencyKey: "customer:1", before: 5, after: null } }]);
  });

  it("refuses bad limits and missing arguments", async () => {
    expect(await cli("group-limit-set", "emails", "k", "0")).toMatchObject({ code: 1, stderr: expect.stringContaining("limit must be >= 1") });
    expect(await cli("group-limit-set", "emails", "k")).toMatchObject({ code: 1, stderr: expect.stringContaining("limit is required") });
    expect(await cli("group-limit-set", "bad queue", "k", "1")).toMatchObject({ code: 1, stderr: "error: invalid queue name\n" });
    expect(await cli("held")).toMatchObject({ code: 1, stderr: expect.stringContaining("queue is required") });
  });

  it("explain says why a job hasn't started: blocking reasons (*) then notes (-); --json gives codes and numbers", async () => {
    await cli("group-limit-set", "emails", "k", "1");
    await cli("enqueue", "emails", "x", "--concurrency-key", "k");
    await withStore((s) => s.claimNext({ queues: ["emails"], workerId: "w", leaseToken: "t", leaseExpiresAt: Date.now() + 60_000, now: Date.now() }));
    const held = JSON.parse((await cli("enqueue", "emails", "x", "--concurrency-key", "k", "--json")).stdout);
    const out = (await cli("explain", held.id)).stdout.trimEnd().split("\n");
    expect(out).toEqual([`job ${held.id}: waiting in queue emails, concurrency key "k" (held back)`, expect.stringMatching(/^\* Its concurrency group \(queue emails, key "k"\) is full: 1 of 1 running\./)]);
    const e = JSON.parse((await cli("explain", held.id, "--json")).stdout);
    expect(e).toMatchObject({ jobId: held.id, claimable: false, reasons: [{ code: "group_full", blocking: true, details: { active: 1, limit: 1 } }] });
    const plain = JSON.parse((await cli("enqueue", "other", "x", "--json")).stdout);
    expect((await cli("explain", plain.id)).stdout).toMatch(new RegExp(`^job ${plain.id}: waiting in queue other \\(claimable\\)\n- Nothing holds the job back`));
    expect(await cli("explain", "nope")).toMatchObject({ code: 1 });
    expect(await cli("explain")).toMatchObject({ code: 1, stderr: expect.stringContaining("job id is required") });
  });

  it("held shows a queue's full groups and what each holds back", async () => {
    await cli("group-limit-set", "emails", "full", "1");
    for (let i = 0; i < 3; i++) await cli("enqueue", "emails", "x", "--concurrency-key", "full");
    await withStore((s) => s.claimNext({ queues: ["emails"], workerId: "w", leaseToken: "t", leaseExpiresAt: Date.now() + 60_000, now: Date.now() }));
    const out = (await cli("held", "emails")).stdout.trimEnd().split("\n");
    expect(out[0]).toMatch(/^CONCURRENCYKEY\s+LIMIT\s+ACTIVE\s+WAITING$/);
    expect(out[1]).toMatch(/^full\s+1\s+1\s+2$/);
    expect((await cli("held", "emails", "--count-cap", "1")).stdout).toMatch(/full\s+1\s+1\s+1\+/);
    expect(JSON.parse((await cli("held", "emails", "--json")).stdout)).toEqual({ queue: "emails", groups: [{ concurrencyKey: "full", limit: 1, active: 1, waiting: 2, waitingCapped: false }], truncated: false });
    expect((await cli("held", "other")).stdout).toBe("no full groups\n");
  });
});
