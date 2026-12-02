// `conveyor migrate`, its --status and --dry-run, CONVEYOR_AUTO_MIGRATE and the refusals, through
// the real CLI in real processes, on SQLite and (with CONVEYOR_TEST_DATABASE_URL) PostgreSQL.
import { execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { DatabaseSync } from "node:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { checksumOf } from "../../src/storage/migrate.js";
import { MIGRATIONS } from "../../src/storage/migrations.js";
import type { Db } from "../../src/storage/postgres/db.js";
import { PG_MIGRATIONS } from "../../src/storage/postgres/migrations.js";
import { connectPg } from "../../src/storage/postgres/pg-db.js";
import { SCHEMA_VERSION } from "../../src/storage/store.js";
import { tempDir, withoutNodeWarnings } from "../helpers.js";
import { killAll, runTogether, spawnTs } from "../process-harness.js";
import { TEST_DATABASE_URL } from "../store-specs.js";
import { testSchema } from "../pg-schemas.js";

const CLI = fileURLToPath(new URL("../../src/cli/index.ts", import.meta.url));
const MIGRATOR = fileURLToPath(new URL("../fixtures/migrate-process.ts", import.meta.url));

/** Run the CLI in its own process. */
function cli(args: string[], env: NodeJS.ProcessEnv): Promise<{ code: number; stdout: string; stderr: string }> {
  return new Promise((resolve) => {
    execFile(process.execPath, ["--import", "tsx", CLI, ...args], { env: { ...process.env, CONVEYOR_LOG_LEVEL: "warn", ...env }, timeout: 60_000 }, (err, stdout, stderr) =>
      resolve({ code: err ? ((err as { code?: number }).code ?? 1) : 0, stdout, stderr: withoutNodeWarnings(stderr) }),
    );
  });
}

/** A backend: the environment that selects a new, empty database, and ways to look at it directly. */
interface Backend {
  name: string;
  env: NodeJS.ProcessEnv;
  /** The migrations this backend runs. */
  migrations: { version: number; checksum: string }[];
  exists(): Promise<boolean>;
  /** The recorded history, by version. */
  history(): Promise<{ version: number; checksum: string }[]>;
  /** Tamper with the recorded checksum of `version`. */
  editChecksum(version: number): Promise<void>;
  /** Make the database look migrated by a newer release. */
  makeNewer(): Promise<void>;
  cleanup(): Promise<void>;
}

let tmp: ReturnType<typeof tempDir>;
let admin: Db | undefined;
let n = 0;

const backends: { name: string; make(): Promise<Backend> }[] = [
  {
    name: "SQLite",
    make: async () => {
      const file = tmp.file(`m${++n}.db`);
      const withDb = <T>(fn: (db: DatabaseSync) => T): T => {
        const db = new DatabaseSync(file);
        try {
          return fn(db);
        } finally {
          db.close();
        }
      };
      return {
        name: "SQLite",
        env: { CONVEYOR_DB: file, CONVEYOR_DATABASE_URL: "" },
        migrations: MIGRATIONS.map((sql, i) => ({ version: i + 1, checksum: checksumOf(sql) })),
        exists: async () => existsSync(file),
        history: async () => withDb((db) => db.prepare("SELECT version, checksum FROM schema_migrations ORDER BY version").all() as never),
        editChecksum: async (v) => void withDb((db) => db.prepare("UPDATE schema_migrations SET checksum = 'edited' WHERE version = ?").run(v)),
        makeNewer: async () => void withDb((db) => db.exec(`PRAGMA user_version = ${SCHEMA_VERSION + 1}`)),
        cleanup: async () => {},
      };
    },
  },
];
if (TEST_DATABASE_URL) {
  backends.push({
    name: "PostgreSQL",
    make: async () => {
      admin ??= await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      const schema = testSchema("mcli");
      const q = `"${schema}".schema_migrations`;
      return {
        name: "PostgreSQL",
        env: { CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema },
        migrations: PG_MIGRATIONS.map((m) => ({ version: m.version, checksum: m.checksum })),
        exists: async () => (await admin!.query("SELECT 1 FROM pg_namespace WHERE nspname = $1", [schema])).rows.length > 0,
        history: async () => (await admin!.query(`SELECT version, checksum FROM ${q} ORDER BY version`)).rows as never,
        editChecksum: async (v) => void (await admin!.query(`UPDATE ${q} SET checksum = 'edited' WHERE version = $1`, [v])),
        makeNewer: async () => void (await admin!.query(`INSERT INTO ${q} (version, name, checksum, applied_at) VALUES ($1, 'future', 'x', 1)`, [SCHEMA_VERSION + 1])),
        cleanup: async () => void (await admin!.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`)),
      };
    },
  });
}

beforeEach(() => {
  tmp = tempDir();
});

afterEach(() => {
  killAll();
  tmp.cleanup();
});

describe.each(backends)("conveyor migrate on $name", ({ make }) => {
  let b: Backend;
  beforeEach(async () => {
    b = await make();
  });
  afterEach(async () => {
    await b.cleanup();
  });

  it("--status and --dry-run on a new database show everything pending, and change nothing", async () => {
    const status = await cli(["migrate", "--status"], b.env);
    expect(status.code).toBe(0);
    expect(status.stdout).toContain(`schema version 0, this release: ${SCHEMA_VERSION}`);
    expect(status.stdout).toMatch(/applied:\n {2}\(none\)/);
    for (const m of b.migrations) expect(status.stdout).toContain(m.checksum);
    const dry = await cli(["migrate", "--dry-run"], b.env);
    expect(dry.code).toBe(0);
    for (const m of b.migrations) expect(dry.stdout).toContain(`-- migration ${m.version} `);
    expect(dry.stdout).toContain("CREATE TABLE");
    expect(await b.exists()).toBe(false); // not even created
    const json = JSON.parse((await cli(["migrate", "--status", "--json"], b.env)).stdout);
    expect(json).toMatchObject({ exists: false, version: 0, latest: SCHEMA_VERSION, applied: [], error: null });
    expect(json.pending.map((m: { version: number; checksum: string }) => [m.version, m.checksum])).toEqual(b.migrations.map((m) => [m.version, m.checksum]));
  }, 60_000);

  it("migrates, and --status then shows every migration applied with its checksum and nothing pending", async () => {
    const run = await cli(["migrate"], b.env);
    expect({ code: run.code, stderr: run.stderr }).toEqual({ code: 0, stderr: "" });
    expect(run.stdout).toMatch(/^database ready at /);
    expect(await b.history()).toEqual(b.migrations);
    const status = JSON.parse((await cli(["migrate", "--status", "--json"], b.env)).stdout);
    expect(status).toMatchObject({ exists: true, version: SCHEMA_VERSION, pending: [], error: null });
    expect(status.applied.map((m: { version: number; checksum: string; status: string }) => [m.version, m.checksum, m.status])).toEqual(
      b.migrations.map((m) => [m.version, m.checksum, "ok"]),
    );
    expect((await cli(["migrate", "--dry-run"], b.env)).stdout).toContain("nothing to run: the schema is up to date");
    expect((await cli(["migrate"], b.env)).code).toBe(0); // again: nothing to do
    expect(await b.history()).toEqual(b.migrations);
  }, 60_000);

  it("refuses, everywhere, a database whose applied migration was edited: an error, not a re-run", async () => {
    expect((await cli(["migrate"], b.env)).code).toBe(0);
    const edited = b.migrations.at(-1)!.version;
    await b.editChecksum(edited);
    const status = await cli(["migrate", "--status"], b.env);
    expect(status.code).toBe(1);
    expect(status.stdout).toContain(`CHANGED: this release's SQL has checksum ${b.migrations.at(-1)!.checksum}`);
    for (const args of [["migrate"], ["jobs"], ["queues"]]) {
      const res = await cli(args, b.env);
      expect({ args, code: res.code }).toEqual({ args, code: 1 });
      expect(res.stderr).toContain(`migration ${edited} (`);
      expect(res.stderr).toContain("was changed after it was applied");
    }
    expect((await b.history()).find((r) => r.version === edited)!.checksum).toBe("edited"); // nothing re-ran
  }, 60_000);

  it("refuses to start on a database newer than the code", async () => {
    expect((await cli(["migrate"], b.env)).code).toBe(0);
    await b.makeNewer();
    for (const args of [["jobs"], ["migrate"]]) {
      const res = await cli(args, b.env);
      expect(res.code).toBe(1);
      expect(res.stderr).toContain(`database schema version ${SCHEMA_VERSION + 1} is newer than this version of Conveyor supports (${SCHEMA_VERSION}); upgrade Conveyor to open it`);
    }
  }, 60_000);

  it("with CONVEYOR_AUTO_MIGRATE=false, refuses to start on a database that is behind, and starts once it is migrated", async () => {
    const env = { ...b.env, CONVEYOR_AUTO_MIGRATE: "false" };
    const refused = await cli(["jobs"], env);
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain(`database schema version 0 is behind this version of Conveyor (${SCHEMA_VERSION}), and automatic migration is off (CONVEYOR_AUTO_MIGRATE=false): run \`conveyor migrate\` first`);
    expect((await cli(["migrate"], env)).code).toBe(0); // `conveyor migrate` migrates regardless
    const ok = await cli(["jobs", "--json"], env);
    expect({ code: ok.code, stderr: ok.stderr }).toEqual({ code: 0, stderr: "" });
  }, 60_000);

  it("two `conveyor migrate` processes started at the same moment both succeed and leave the schema correct", async () => {
    for (let round = 0; round < 3; round++) {
      if (round > 0) {
        await b.cleanup();
        b = await make();
      }
      const procs = [0, 1].map((i) => spawnTs(MIGRATOR, [JSON.stringify(b.env)], `migrator ${i}`));
      await runTogether(procs, 60_000);
      for (const p of procs) {
        expect({ round, code: await p.exited, stderr: withoutNodeWarnings(p.stderr()) }).toEqual({ round, code: 0, stderr: "" });
        const out = p.stdout(); // "ready", then the JSON
        expect(JSON.parse(out.slice(out.indexOf("{")))).toMatchObject({ version: SCHEMA_VERSION });
      }
      expect(await b.history()).toEqual(b.migrations); // each migration applied and recorded once
      const status = JSON.parse((await cli(["migrate", "--status", "--json"], b.env)).stdout);
      expect(status).toMatchObject({ version: SCHEMA_VERSION, pending: [], error: null });
    }
  }, 120_000);
});

describe("choosing the backend", () => {
  it("refuses --db together with CONVEYOR_DATABASE_URL, before connecting", async () => {
    const res = await cli(["jobs", "--db", tmp.file()], { CONVEYOR_DATABASE_URL: "postgres://nobody@127.0.0.1:1/none" });
    expect(res.code).toBe(1);
    expect(res.stderr).toContain("--db selects a SQLite file, but CONVEYOR_DATABASE_URL selects PostgreSQL: use one or the other");
    expect(existsSync(tmp.file())).toBe(false);
  }, 60_000);

  it("refuses a CONVEYOR_DATABASE_URL that isn't a PostgreSQL URL, without showing its password", async () => {
    const res = await cli(["jobs"], { CONVEYOR_DATABASE_URL: "mysql://app:hunter2@db/jobs" });
    expect(res.code).toBe(1);
    expect(res.stderr).toContain("CONVEYOR_DATABASE_URL must be a postgres:// or postgresql:// URL");
    expect(res.stderr).not.toContain("hunter2");
  }, 60_000);

  it.runIf(TEST_DATABASE_URL)("uses PostgreSQL when the URL is set, ignoring CONVEYOR_DB with a warning", async () => {
    const schema = testSchema("mcliwarn");
    try {
      const res = await cli(["migrate"], { CONVEYOR_DATABASE_URL: TEST_DATABASE_URL, CONVEYOR_DATABASE_SCHEMA: schema, CONVEYOR_DB: tmp.file() });
      expect(res.code).toBe(0);
      expect(res.stdout).toContain(`(schema ${schema})`);
      expect(res.stderr).toContain(`CONVEYOR_DB (${tmp.file()}) is ignored: CONVEYOR_DATABASE_URL is set, so Conveyor uses PostgreSQL`);
      expect(existsSync(tmp.file())).toBe(false);
    } finally {
      admin ??= await connectPg(TEST_DATABASE_URL!, { poolSize: 2 });
      await admin.exec(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    }
  }, 60_000);
});
