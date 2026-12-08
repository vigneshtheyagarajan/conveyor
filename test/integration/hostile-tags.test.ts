// The same hostile tags, fed to every path that takes a tag: the library (enqueue, tag changes,
// schedules, webhooks, listing and bulk filters), the HTTP API (the same, and the event stream),
// the CLI (enqueue, schedule-add, jobs, bulk preview) and an import (a job's, a schedule's and a
// webhook's tags in an export file). Every path must accept exactly the same tags and refuse the
// rest, with nothing stored (docs/tags.md, "Abuse and limits").
//
// Two kinds of path, with one difference between them, on purpose:
// - a caller's (library, HTTP, CLI): a repeated tag counts once;
// - the stored form (a store's insert, an import): a repeat is refused, since Conveyor never
//   stores one (an export that holds one was written or edited outside Conveyor).
// Comma lists (`?tags=`, `--tags`) can't carry a tag with a comma; "" there means no tags at all.
import { PassThrough } from "node:stream";
import type { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { main } from "../../src/cli/index.js";
import { Conveyor } from "../../src/core/conveyor.js";
import { ValidationError } from "../../src/core/errors.js";
import { DEFAULT_TENANT } from "../../src/core/tenant.js";
import { MAX_FILTER_TAGS, MAX_TAGS, type Job } from "../../src/core/types.js";
import { Scheduler } from "../../src/scheduler/scheduler.js";
import { PostgresStore } from "../../src/storage/postgres/postgres-store.js";
import { SqliteStore } from "../../src/storage/sqlite-store.js";
import { exportSqlite, ImportMismatch, importPostgres } from "../../src/storage/transfer.js";
import { WebhookDispatcher } from "../../src/webhooks/dispatcher.js";
import { tempDir } from "../helpers.js";
import { createPGlite, pgliteDb } from "../pglite-db.js";
import { startApi, type Api } from "./api-harness.js";

/** Tags every path must accept. */
const GOOD = ["a", "0", "customer:42", "A-b_c.d:e", "Z".repeat(64), "spring-sale", "x9"];
/** Tags every path must refuse (none has a comma; "" is below, with the lists). */
const BAD = [
  " a", // no trimming anywhere
  "a ",
  "-a", // must start with a letter or digit
  "_a",
  ".a",
  ":a",
  "a b",
  "a/b",
  "a;b",
  "a'b",
  'a"b',
  "a%20b",
  "ä", // ASCII only
  "Ａ", // a fullwidth A
  "😀",
  "a\u0000b",
  "a\nb",
  "a\tb",
  "Z".repeat(65),
  "x".repeat(100_000),
];

const T = Date.UTC(2026, 0, 5, 12, 0, 0);

let api: Api;
let lib: Conveyor;
let webhooks: WebhookDispatcher;
let scheduler: Scheduler;
let tmp: ReturnType<typeof tempDir>;
let cliDb: string;
let n = 0;

beforeAll(async () => {
  api = await startApi({ config: { bulkMaxCallsPerMinute: 0, webhookAllowPrivate: true } });
  lib = api.conveyor;
  webhooks = new WebhookDispatcher(lib, async () => new Response("ok"));
  scheduler = new Scheduler(lib);
  tmp = tempDir();
  cliDb = tmp.file();
  vi.stubEnv("CONVEYOR_DATABASE_URL", "");
  expect(await cli("migrate")).toMatchObject({ code: 0 });
});
afterAll(async () => {
  await api.close();
  vi.unstubAllEnvs();
  tmp.cleanup();
});

async function cli(...args: string[]) {
  const out: string[] = [];
  const err: string[] = [];
  const o = vi.spyOn(process.stdout, "write").mockImplementation((c) => (out.push(String(c)), true));
  const e = vi.spyOn(process.stderr, "write").mockImplementation((c) => (err.push(String(c)), true));
  try {
    return { code: await main([...args, "--db", cliDb]), stdout: out.join(""), stderr: err.join("") };
  } finally {
    o.mockRestore();
    e.mockRestore();
  }
}

/** Whether a call went through (true) or was refused as bad input (false); anything else fails the test. */
async function accepted(call: () => Promise<unknown>): Promise<boolean> {
  try {
    await call();
    return true;
  } catch (err) {
    if (err instanceof ValidationError) return false;
    throw err;
  }
}
/** An HTTP answer: 2xx accepted, 400 validation_error refused, anything else fails the test. */
function http(res: { status: number; body: { error?: { code: string } } }): boolean {
  if (res.status >= 200 && res.status < 300) return true;
  expect({ status: res.status, code: res.body?.error?.code }).toEqual({ status: 400, code: "validation_error" });
  return false;
}
/** A CLI run: exit 0 accepted, exit 1 with an error refused. */
function exit(res: { code: number; stderr: string }): boolean {
  if (res.code === 0) return true;
  expect(res.stderr).toMatch(/^error: /);
  return false;
}
const q = (tags: string) => encodeURIComponent(tags);

/** Every path that takes one job's tags, with `tags` as that path's callers give them. */
const JOB_PATHS: Record<string, (tags: string[]) => Promise<boolean>> = {
  "library: enqueue": (tags) => accepted(() => lib.enqueue({ queue: "q", name: "x", tags })),
  "library: enqueueFlow": (tags) => accepted(() => lib.enqueueFlow({ jobs: [{ key: "a", queue: "q", name: "x", tags }] })),
  "library: addTags": async (tags) => {
    const job = await lib.enqueue({ queue: "q", name: "x" });
    return accepted(() => lib.addTags(job.id, tags));
  },
  "library: Scheduler.create": (tags) => accepted(() => scheduler.create({ name: `s${n++}`, queue: "q", jobName: "x", cron: "0 3 * * *", tags })),
  "HTTP: POST /v1/jobs": async (tags) => http(await api.req("POST", "/v1/jobs", { body: { queue: "q", name: "x", tags } })),
  "HTTP: POST /v1/jobs/bulk": async (tags) => http(await api.req("POST", "/v1/jobs/bulk", { body: { jobs: [{ queue: "q", name: "x", tags }] } })),
  "HTTP: POST /v1/flows": async (tags) => http(await api.req("POST", "/v1/flows", { body: { jobs: [{ key: "a", queue: "q", name: "x", tags }] } })),
  "HTTP: POST /v1/schedules": async (tags) => http(await api.req("POST", "/v1/schedules", { body: { name: `s${n++}`, queue: "q", jobName: "x", cron: "0 3 * * *", tags } })),
  "HTTP: PATCH /v1/schedules/:id": async (tags) => {
    const s = await scheduler.create({ name: `s${n++}`, queue: "q", jobName: "x", cron: "0 3 * * *" });
    return http(await api.req("PATCH", `/v1/schedules/${s.id}`, { body: { tags } }));
  },
};
/** The same, for paths that take a comma list (no tag with a comma, no empty list). */
const JOB_LIST_PATHS: Record<string, (list: string) => Promise<boolean>> = {
  "CLI: enqueue --tags": async (list) => exit(await cli("enqueue", "q", "x", `--tags=${list}`)),
  "CLI: schedule-add --tags": async (list) => exit(await cli("schedule-add", `s${n++}`, "--queue", "q", "--job", "x", "--cron", "0 3 * * *", `--tags=${list}`)),
};
/** Every path that takes a tag filter. */
const FILTER_PATHS: Record<string, (tags: string[]) => Promise<boolean>> = {
  "library: listJobs": (tags) => accepted(() => lib.listJobs({ tags })),
  "library: previewBulk": (tags) => accepted(() => lib.previewBulk({ tags })),
  "library: bulk": (tags) => accepted(() => lib.bulk("cancel", { tags, queue: "nothing-here" })),
  "library: webhook create": (tags) => accepted(() => webhooks.create({ url: "https://example.test/h", events: ["*"], tags })),
  "HTTP: POST /v1/bulk/preview": async (tags) => http(await api.req("POST", "/v1/bulk/preview", { body: { tags } })),
  "HTTP: POST /v1/bulk/cancel": async (tags) => http(await api.req("POST", "/v1/bulk/cancel", { body: { tags, queue: "nothing-here" } })),
  "HTTP: POST /v1/webhooks": async (tags) => http(await api.req("POST", "/v1/webhooks", { body: { url: "https://example.test/h", events: ["*"], tags } })),
};
const FILTER_LIST_PATHS: Record<string, (list: string) => Promise<boolean>> = {
  "HTTP: GET /v1/jobs?tags=": async (list) => http(await api.req("GET", `/v1/jobs?tags=${q(list)}`)),
  "HTTP: GET /v1/events?tags=": async (list) => http(await api.req("GET", `/v1/events?tags=${q(list)}`)),
  "CLI: jobs --tags": async (list) => exit(await cli("jobs", `--tags=${list}`)),
  "CLI: bulk preview --tags": async (list) => exit(await cli("bulk", "preview", `--tags=${list}`)),
};

describe("one tag, on every path that takes a job's tags", () => {
  it.each(Object.keys(JOB_PATHS))("%s: accepts the good tags and refuses the bad ones", async (path) => {
    for (const tag of GOOD) expect({ path, tag, accepted: await JOB_PATHS[path]!([tag]) }).toEqual({ path, tag, accepted: true });
    for (const tag of BAD) expect({ path, tag: tag.slice(0, 20), accepted: await JOB_PATHS[path]!([tag]) }).toEqual({ path, tag: tag.slice(0, 20), accepted: false });
  });

  it.each(Object.keys(JOB_LIST_PATHS))("%s: the same", async (path) => {
    for (const tag of GOOD) expect({ path, tag, accepted: await JOB_LIST_PATHS[path]!(tag) }).toEqual({ path, tag, accepted: true });
    for (const tag of BAD) expect({ path, tag: tag.slice(0, 20), accepted: await JOB_LIST_PATHS[path]!(tag) }).toEqual({ path, tag: tag.slice(0, 20), accepted: false });
  });

  it("nothing refused was stored: every stored tag is a good one", async () => {
    const stored = new Set([...(await lib.listJobs({ limit: 500 })).items.flatMap((j) => j.tags), ...(await scheduler.list()).flatMap((s) => s.tags)]);
    const cliStore = new SqliteStore(cliDb);
    try {
      for (const j of (await cliStore.forTenant(DEFAULT_TENANT).listJobs({ limit: 500 })).items) for (const t of j.tags) stored.add(t);
      for (const s of await cliStore.forTenant(DEFAULT_TENANT).listSchedules()) for (const t of s.tags) stored.add(t);
    } finally {
      await cliStore.close();
    }
    expect([...stored].sort()).toEqual([...GOOD].sort());
  });
});

describe("one tag, on every path that takes a tag filter", () => {
  it.each(Object.keys(FILTER_PATHS))("%s: accepts the good tags and refuses the bad ones", async (path) => {
    for (const tag of GOOD) expect({ path, tag, accepted: await FILTER_PATHS[path]!([tag]) }).toEqual({ path, tag, accepted: true });
    for (const tag of BAD) expect({ path, tag: tag.slice(0, 20), accepted: await FILTER_PATHS[path]!([tag]) }).toEqual({ path, tag: tag.slice(0, 20), accepted: false });
  });

  it.each(Object.keys(FILTER_LIST_PATHS))("%s: the same", async (path) => {
    for (const tag of GOOD) expect({ path, tag, accepted: await FILTER_LIST_PATHS[path]!(tag) }).toEqual({ path, tag, accepted: true });
    for (const tag of BAD.filter((t) => t.length < 5000)) expect({ path, tag: tag.slice(0, 20), accepted: await FILTER_LIST_PATHS[path]!(tag) }).toEqual({ path, tag: tag.slice(0, 20), accepted: false });
  });
});

describe("lists of tags", () => {
  const many = (k: number) => Array.from({ length: k }, (_, i) => `t${i}`);

  it(`a job: at most ${MAX_TAGS} (repeats counting once), an empty tag refused; the same on every path`, async () => {
    const cases: [string[], string, boolean][] = [
      [many(MAX_TAGS), many(MAX_TAGS).join(","), true],
      [many(MAX_TAGS + 1), many(MAX_TAGS + 1).join(","), false],
      [[...many(MAX_TAGS), "t0"], [...many(MAX_TAGS), "t0"].join(","), true],
      [["a", ""], "a,", false],
      [["", "a"], ",a", false],
      [["a", "", "b"], "a,,b", false],
      [["a", " b"], "a, b", false],
    ];
    for (const [tags, list, ok] of cases) {
      for (const [path, call] of Object.entries(JOB_PATHS)) expect({ path, tags, accepted: await call(tags) }).toEqual({ path, tags, accepted: ok });
      for (const [path, call] of Object.entries(JOB_LIST_PATHS)) expect({ path, list, accepted: await call(list) }).toEqual({ path, list, accepted: ok });
    }
  });

  it(`a filter: at most ${MAX_FILTER_TAGS} (repeats counting once), an empty tag refused; the same on every path`, async () => {
    const cases: [string[], string, boolean][] = [
      [many(MAX_FILTER_TAGS), many(MAX_FILTER_TAGS).join(","), true],
      [many(MAX_FILTER_TAGS + 1), many(MAX_FILTER_TAGS + 1).join(","), false],
      [[...many(MAX_FILTER_TAGS), "t1", "t1"], [...many(MAX_FILTER_TAGS), "t1", "t1"].join(","), true],
      [["a", ""], "a,", false],
      [["a", "", "b"], "a,,b", false],
      [["a", " b"], "a, b", false],
    ];
    for (const [tags, list, ok] of cases) {
      for (const [path, call] of Object.entries(FILTER_PATHS)) expect({ path, tags, accepted: await call(tags) }).toEqual({ path, tags, accepted: ok });
      for (const [path, call] of Object.entries(FILTER_LIST_PATHS)) expect({ path, list, accepted: await call(list) }).toEqual({ path, list, accepted: ok });
    }
  });

  it("not a list of strings: refused by every path that takes JSON", async () => {
    for (const tags of ["a", 5, { a: 1 }, [1], [null], [["a"]], [true]] as unknown as string[][]) {
      for (const [path, call] of [...Object.entries(JOB_PATHS), ...Object.entries(FILTER_PATHS)]) expect({ path, tags, accepted: await call(tags) }).toEqual({ path, tags, accepted: false });
    }
  });

  it("a comma list given empty is no tags at all (?tags=, --tags=), as an absent one", async () => {
    for (const [path, call] of [...Object.entries(JOB_LIST_PATHS), ...Object.entries(FILTER_LIST_PATHS)]) expect({ path, accepted: await call("") }).toEqual({ path, accepted: true });
  });
});

describe("an import: the stored form's rules (the stores' own: a repeat is refused)", () => {
  let pg: PGlite;
  let target: PostgresStore;
  let source: SqliteStore;
  let srcTmp: ReturnType<typeof tempDir>;
  let schema = 0;

  beforeAll(async () => {
    pg = await createPGlite();
  }, 120_000);
  afterAll(async () => {
    await pg.close();
  });
  beforeEach(async () => {
    srcTmp = tempDir();
    source = new SqliteStore(srcTmp.file());
    const c = new Conveyor({ store: source, clock: { now: () => T } as never });
    await c.init();
    await c.enqueue({ queue: "q", name: "x" });
    await new Scheduler(c).create({ name: "s", queue: "q", jobName: "x", cron: "0 3 * * *" });
    await source.forTenant(DEFAULT_TENANT).insertWebhook({ id: "hook", url: "https://example.test/h", secret: "s", events: ["*"], queues: [], tags: [], tagMatch: "all", enabled: true, createdAt: T, previousSecret: null, previousSecretExpiresAt: null });
    target = new PostgresStore({ db: pgliteDb(pg, { shared: true }), schema: `hostile_${schema++}` });
  });
  afterEach(async () => {
    await source.close();
    srcTmp.cleanup();
  });

  /** Export the source with `sql` applied to it first (bypassing every check, as an edited database or file would). */
  async function importWith(sql: string, verifyOnly: boolean, edit: (text: string) => string = (t) => t): Promise<"imported" | "refused" | "mismatch"> {
    if (sql) source.db.exec(sql);
    const out = new PassThrough();
    const chunks: Buffer[] = [];
    out.on("data", (c: Buffer) => chunks.push(c));
    await exportSqlite(source.db, out, T);
    out.end();
    const text = edit(Buffer.concat(chunks).toString("utf8"));
    const input = new PassThrough();
    input.end(text);
    try {
      await importPostgres(target, input, { verifyOnly });
      return "imported";
    } catch (err) {
      if (err instanceof ImportMismatch) return "mismatch";
      if (/whose tags no path of Conveyor accepts/.test((err as Error).message)) return "refused";
      throw err;
    }
  }
  const json = (tags: unknown) => `'${JSON.stringify(tags).replace(/'/g, "''")}'`;

  it("imports good tags (a job's, a schedule's, a webhook's filter) as they are", async () => {
    await target.migrate();
    expect(await importWith(`UPDATE jobs SET tags = ${json(GOOD.slice(0, MAX_TAGS))}; UPDATE schedules SET tags = ${json(["a", "b"])}; UPDATE webhooks SET tags = ${json(["a"])}, tag_match = 'any'`, false)).toBe("imported");
    const jobs: Job[] = (await target.forTenant(DEFAULT_TENANT).listJobs({})).items;
    expect(jobs.map((j) => j.tags)).toEqual([GOOD.slice(0, MAX_TAGS)]);
    expect((await target.forTenant(DEFAULT_TENANT).getWebhook("hook"))).toMatchObject({ tags: ["a"], tagMatch: "any" });
  });

  it.each([
    ["a bad tag in a job", (t: string) => `UPDATE jobs SET tags = ${json([t])}`],
    ["a bad tag in a schedule", (t: string) => `UPDATE schedules SET tags = ${json([t])}`],
    ["a bad tag in a webhook's filter", (t: string) => `UPDATE webhooks SET tags = ${json([t])}`],
  ])("refuses %s, for every bad tag (verifying only: nothing is written either way)", async (_label, sql) => {
    await target.migrate();
    for (const tag of [...BAD, ""]) expect({ tag: tag.slice(0, 20), result: await importWith(sql(tag), true) }).toEqual({ tag: tag.slice(0, 20), result: "refused" });
    // A good one gets past the check (and the verification then finds the empty target different).
    expect(await importWith(sql("ok"), true)).toBe("mismatch");
  });

  it.each([
    ["too many tags for a job", `UPDATE jobs SET tags = ${json(Array.from({ length: MAX_TAGS + 1 }, (_, i) => `t${i}`))}`],
    ["a repeated tag (never stored by Conveyor)", `UPDATE jobs SET tags = ${json(["a", "a"])}`],
    ["too many tags for a webhook's filter", `UPDATE webhooks SET tags = ${json(Array.from({ length: MAX_FILTER_TAGS + 1 }, (_, i) => `t${i}`))}`],
    ["tags that aren't strings", `UPDATE jobs SET tags = '[1]'`],
    ["a webhook filter's tag_match other than all or any", `PRAGMA ignore_check_constraints = ON; UPDATE webhooks SET tag_match = 'most'`],
  ])("refuses %s", async (_label, sql) => {
    await target.migrate();
    expect(await importWith(sql, true)).toBe("refused");
  });

  // (SQLite's tag indexes refuse a tags column that isn't JSON, so only an edited file can hold one.)
  it("refuses an edited file whose tags aren't a JSON array", async () => {
    await target.migrate();
    const edit = (text: string) => text.split("\n").map((l) => (l.startsWith('{"t":"jobs"') ? l.replace('"[]"', '"a,b"') : l)).join("\n");
    expect(await importWith("", true, (t) => t)).toBe("mismatch");
    expect(await importWith("", true, edit)).toBe("refused");
  });
});
