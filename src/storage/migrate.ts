// The migration runner every backend shares.
//
// Each backend has its own list of migrations (its own SQL), numbered by schema version: a
// version means the same logical schema everywhere (see SCHEMA_VERSION). What the runner decides
// (what to apply next, what to record, what to refuse) is `planMigration`, a pure function of the
// code's list and the database's state. A backend supplies two things: reading that state, and
// carrying out a plan in one transaction that holds its migration lock and re-reads the state
// first, so that processes migrating at the same moment take turns and each sees what the
// others applied.
//
// Applied migrations are recorded in a `schema_migrations` table with the SHA-256 of their SQL,
// so a migration that was edited after it shipped is refused instead of silently diverging:
// migrations are append-only.
import { createHash } from "node:crypto";

export interface Migration {
  /** The schema version this migration brings the database to. */
  version: number;
  name: string;
  sql: string;
  /** SHA-256 of `sql`, hex. */
  checksum: string;
  /**
   * A baseline creates the whole schema at `version` in one step, for an empty database only.
   * (PostgreSQL starts at a baseline; SQLite has its full history.)
   */
  baseline?: boolean;
}

export function defineMigrations(list: Omit<Migration, "checksum">[]): Migration[] {
  const out = list.map((m) => ({ ...m, checksum: checksumOf(m.sql) }));
  out.forEach((m, i) => {
    if (m.baseline && i !== 0) throw new Error(`migration ${m.version}: only the first migration can be a baseline`);
    const prev = out[i - 1];
    if (prev && m.version !== prev.version + 1) throw new Error(`migration ${m.version} does not follow ${prev.version}`);
    if (i === 0 && !m.baseline && m.version !== 1) throw new Error(`the first migration must be version 1 or a baseline, not ${m.version}`);
  });
  return out;
}

export function checksumOf(sql: string): string {
  return createHash("sha256").update(sql).digest("hex");
}

/** A database's migration state. */
export interface MigrationState {
  /** The schema version the database is at (0 for an empty one). */
  version: number;
  /** The rows of its schema_migrations table (none if there is no table yet). */
  recorded: { version: number; checksum: string; name?: string; appliedAt?: number | null }[];
}

/** What one step does, in one transaction. */
export interface MigrationPlan {
  /**
   * Migrations the database already has but hasn't recorded, to record now (with no applied
   * time). A SQLite database migrated before schema_migrations existed has only its version.
   */
  record: Migration[];
  /** The next migration to apply, if the database is behind. */
  apply: Migration | undefined;
  /** The database's version once this step is done. */
  version: number;
}

export const isDone = (plan: MigrationPlan) => plan.record.length === 0 && plan.apply === undefined;

/**
 * Decide the next step. Throws, changing nothing, for a database that this code must not touch:
 * one at a newer version, one whose recorded migrations differ from the code's (edited after they
 * were applied, or unknown to it), or one a baseline can't upgrade.
 */
export function planMigration(migrations: Migration[], state: MigrationState): MigrationPlan {
  const latest = migrations.at(-1)?.version ?? 0;
  if (state.version > latest) {
    // Written by a newer release; running older code against it could corrupt data.
    throw new Error(
      `database schema version ${state.version} is newer than this version of Conveyor supports (${latest}); upgrade Conveyor to open it`,
    );
  }
  const byVersion = new Map(migrations.map((m) => [m.version, m]));
  const recorded = new Set<number>();
  for (const row of state.recorded) {
    const m = byVersion.get(row.version);
    if (!m) throw new Error(`schema_migrations records migration ${row.version}, which this version of Conveyor doesn't have`);
    if (row.version > state.version) {
      throw new Error(`schema_migrations records migration ${row.version}, but the database is at version ${state.version}`);
    }
    if (row.checksum !== m.checksum) {
      throw new Error(
        `migration ${m.version} (${m.name}) was changed after it was applied: its checksum is ${m.checksum}, the database recorded ${row.checksum}. ` +
          "Migrations are append-only; restore it and add a new migration instead",
      );
    }
    recorded.add(row.version);
  }
  const record = migrations.filter((m) => m.version <= state.version && !recorded.has(m.version));
  if (state.version === latest) return { record, apply: undefined, version: state.version };
  const apply = migrations.find((m) => m.version > state.version)!;
  if (apply.baseline && state.version !== 0) {
    throw new Error(`database schema version ${state.version} can't be upgraded: this version of Conveyor starts at a baseline (version ${apply.version})`);
  }
  return { record, apply, version: apply.version };
}

/** One migration the database has, as `conveyor migrate --status` shows it. */
export interface AppliedMigration {
  version: number;
  name: string;
  /** The checksum recorded when it was applied (null: applied before schema_migrations existed). */
  checksum: string | null;
  /** The checksum of this version's SQL in this release (null: this release doesn't have it). */
  expected: string | null;
  /** ms since the epoch; null if unknown. */
  appliedAt: number | null;
  /**
   * ok: recorded, same checksum. unrecorded: applied (the version says so) but not recorded yet;
   * the next migrate() records it. changed: edited since it was applied. unknown: this release
   * doesn't have it.
   */
  status: "ok" | "unrecorded" | "changed" | "unknown";
}

export interface MigrationStatus {
  /** The database's schema version, and the one this release migrates to. */
  version: number;
  latest: number;
  applied: AppliedMigration[];
  /** What migrate() would apply, in order (with the SQL as it would run). */
  pending: Migration[];
  /** Why migrate() would refuse this database (a newer version, an edited migration), or null. */
  error: string | null;
}

/**
 * Where a database stands, without changing anything: what it has, what would be applied and
 * what would be refused. Replays the runner's own plans on a copy of the state, so it can't
 * disagree with what migrate() does.
 */
export function migrationStatus(migrations: Migration[], state: MigrationState): MigrationStatus {
  const latest = migrations.at(-1)?.version ?? 0;
  const byVersion = new Map(migrations.map((m) => [m.version, m]));
  const recorded = new Map(state.recorded.map((r) => [r.version, r]));
  const applied: AppliedMigration[] = [];
  const versions = new Set([...state.recorded.map((r) => r.version), ...migrations.filter((m) => m.version <= state.version).map((m) => m.version)]);
  for (const version of [...versions].sort((a, b) => a - b)) {
    const r = recorded.get(version);
    const m = byVersion.get(version);
    applied.push({
      version,
      name: r?.name ?? m?.name ?? "?",
      checksum: r?.checksum ?? null,
      expected: m?.checksum ?? null,
      appliedAt: r?.appliedAt ?? null,
      status: !m ? "unknown" : !r ? "unrecorded" : r.checksum === m.checksum ? "ok" : "changed",
    });
  }
  const pending: Migration[] = [];
  let error: string | null = null;
  try {
    const sim: MigrationState = structuredClone(state);
    for (;;) {
      const plan = planMigration(migrations, sim);
      for (const m of plan.record) sim.recorded.push({ version: m.version, checksum: m.checksum });
      if (!plan.apply) break;
      pending.push(plan.apply);
      sim.recorded.push({ version: plan.apply.version, checksum: plan.apply.checksum });
      sim.version = plan.apply.version;
    }
  } catch (err) {
    error = (err as Error).message;
  }
  return { version: state.version, latest, applied, pending, error };
}

/**
 * For a process that must not migrate (CONVEYOR_AUTO_MIGRATE=false): throws unless the
 * database is exactly up to date. A newer or edited database is refused as migrate() would.
 */
export function assertUpToDate(status: MigrationStatus): void {
  if (status.error) throw new Error(status.error);
  if (status.pending.length > 0) {
    throw new Error(
      `database schema version ${status.version} is behind this version of Conveyor (${status.latest}), and automatic migration is off ` +
        "(CONVEYOR_AUTO_MIGRATE=false): run `conveyor migrate` first",
    );
  }
}

/** What a backend provides to the runner. */
export interface MigrationTarget {
  /** The state, read without the migration lock (a fast check on every start). */
  readState(): Promise<MigrationState>;
  /**
   * In one transaction that holds the migration lock: read the state, call `plan` with it, and
   * carry out the plan (record, then apply and record the applied migration). Returns the plan.
   * If anything fails, nothing of the step is kept.
   */
  step(plan: (state: MigrationState) => MigrationPlan): Promise<MigrationPlan>;
}

/**
 * Bring the schema up to date, one migration per transaction, and return the version. An
 * up-to-date database (the usual case) is only read. Safe when several processes migrate at
 * once: each step re-reads the state under the lock.
 */
export async function runMigrations(target: MigrationTarget, migrations: Migration[]): Promise<number> {
  const latest = migrations.at(-1)?.version ?? 0;
  let plan = planMigration(migrations, await target.readState());
  while (!isDone(plan)) {
    plan = await target.step((state) => planMigration(migrations, state));
    // A step that reached the latest version recorded everything before it too: done.
    if (plan.version === latest) break;
  }
  return plan.version;
}
