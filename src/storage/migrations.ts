// SQLite's migrations, applied in order by the shared runner (migrate.ts). The version is the
// position in this list (1-based) and is kept in PRAGMA user_version, as it always has been; each
// applied migration is also recorded in schema_migrations with its checksum. Append only: an
// edited entry is refused on every database that applied it.
import { defineMigrations, type Migration } from "./migrate.js";

export const MIGRATIONS: string[] = [
  // 1 - jobs
  `
  CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    name TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT 'null',
    state TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    backoff TEXT,
    timeout_ms INTEGER NOT NULL DEFAULT 0,
    run_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    worker_id TEXT,
    lease_token TEXT,
    lease_expires_at INTEGER,
    progress REAL NOT NULL DEFAULT 0,
    result TEXT,
    last_error TEXT
  );
  CREATE INDEX idx_jobs_claim ON jobs (queue, state, priority DESC, run_at, id);
  CREATE INDEX idx_jobs_lease ON jobs (state, lease_expires_at);
  `,
  // 2 - queues
  `
  CREATE TABLE queues (
    name TEXT PRIMARY KEY,
    paused INTEGER NOT NULL DEFAULT 0,
    concurrency INTEGER NOT NULL DEFAULT 0,
    rate_limit_max INTEGER NOT NULL DEFAULT 0,
    rate_limit_interval_ms INTEGER NOT NULL DEFAULT 0,
    default_max_attempts INTEGER NOT NULL DEFAULT 3,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  `,
  // 3 - unique keys and job history
  `
  ALTER TABLE jobs ADD COLUMN unique_key TEXT;
  CREATE INDEX idx_jobs_unique ON jobs (queue, unique_key);
  CREATE TABLE job_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    type TEXT NOT NULL,
    data TEXT,
    at INTEGER NOT NULL
  );
  CREATE INDEX idx_job_events_job ON job_events (job_id, id);
  `,
  // 4 - schedules
  `
  CREATE TABLE schedules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    queue TEXT NOT NULL,
    job_name TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT 'null',
    cron TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    enabled INTEGER NOT NULL DEFAULT 1,
    overlap TEXT NOT NULL DEFAULT 'allow',
    next_run_at INTEGER NOT NULL,
    last_run_at INTEGER,
    last_job_id TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE INDEX idx_schedules_due ON schedules (enabled, next_run_at);
  ALTER TABLE jobs ADD COLUMN schedule_id TEXT;
  CREATE INDEX idx_jobs_schedule ON jobs (schedule_id, state);
  `,
  // 5 - webhooks
  `
  CREATE TABLE webhooks (
    id TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    secret TEXT NOT NULL,
    events TEXT NOT NULL,
    queues TEXT NOT NULL DEFAULT '[]',
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at INTEGER NOT NULL
  );
  CREATE TABLE webhook_deliveries (
    id TEXT PRIMARY KEY,
    webhook_id TEXT NOT NULL REFERENCES webhooks(id) ON DELETE CASCADE,
    event TEXT NOT NULL,
    body TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_status_code INTEGER,
    last_error TEXT,
    next_attempt_at INTEGER,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
  );
  CREATE INDEX idx_deliveries_webhook ON webhook_deliveries (webhook_id, created_at);
  `,
  // 6 - api tokens
  `
  CREATE TABLE api_tokens (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    hash TEXT NOT NULL UNIQUE,
    scopes TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    last_used_at INTEGER,
    revoked_at INTEGER
  );
  `,
  // 7 - find pending webhook deliveries to resume after a restart
  `
  CREATE INDEX idx_deliveries_pending ON webhook_deliveries (status, next_attempt_at);
  `,
  // 8 - at most one unfinished job per (queue, unique_key), enforced by the database.
  //
  // Older versions could create duplicates (two enqueues racing), and the unique index can't be
  // created over them. So first, for each (queue, unique_key) with several unfinished jobs, one
  // keeps the key: an active job if there is one (it is already running), otherwise the oldest
  // (the first enqueued). The others:
  //   - waiting or delayed: cancelled. They have not run, and not running a second copy is what
  //     the unique key is for.
  //   - active: keep running, but lose the key (unique_key = NULL). Cancelling a running job
  //     would not undo the run, only lose its result.
  // Every change is recorded in job_events with the id of the job that kept the key.
  `
  CREATE TEMP TABLE unique_key_duplicates AS
    SELECT id, state, unique_key, FIRST_VALUE(id) OVER w AS kept_id, ROW_NUMBER() OVER w AS n
      FROM jobs
     WHERE unique_key IS NOT NULL AND state IN ('delayed', 'waiting', 'active')
    WINDOW w AS (PARTITION BY queue, unique_key ORDER BY state = 'active' DESC, id);
  DELETE FROM unique_key_duplicates WHERE n = 1;

  INSERT INTO job_events (job_id, type, data, at)
    SELECT id,
           CASE WHEN state = 'active' THEN 'unique_key_released' ELSE 'cancelled' END,
           CASE WHEN state = 'active'
                THEN json_object('uniqueKey', unique_key, 'keptJobId', kept_id)
                ELSE json_object('previousState', state, 'reason', 'duplicate unique key', 'keptJobId', kept_id)
           END,
           CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER)
      FROM unique_key_duplicates ORDER BY id;
  UPDATE jobs
     SET state = 'cancelled', lease_token = NULL, lease_expires_at = NULL,
         finished_at = CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER),
         updated_at = CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER)
   WHERE id IN (SELECT id FROM unique_key_duplicates WHERE state != 'active');
  UPDATE jobs
     SET unique_key = NULL, updated_at = CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER)
   WHERE id IN (SELECT id FROM unique_key_duplicates WHERE state = 'active');
  DROP TABLE unique_key_duplicates;

  CREATE UNIQUE INDEX idx_jobs_unique_unfinished ON jobs (queue, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('delayed', 'waiting', 'active');
  `,
  // 9 - job dependencies and flows
  // Edges never change once written: whether a child can run is worked out from its parents'
  // states each time, so there is no counter to drift. terminated_by marks jobs cancelled
  // because a dependency failed, so retrying that dependency can bring them back.
  // parent_id has no foreign key: an edge outlives its parent (which retention may delete once
  // the child has finished) so that the child can never be retried without it. Edges go with
  // their child. Parents are checked to exist when the edge is inserted.
  `
  -- A blocked job holds its unique key like any unfinished job: it can become waiting at any
  -- moment, and the index (migration 8) must not be able to refuse that. (An index can't be
  -- altered, so it is dropped and created again.)
  DROP INDEX idx_jobs_unique_unfinished;
  CREATE UNIQUE INDEX idx_jobs_unique_unfinished ON jobs (queue, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('blocked', 'delayed', 'waiting', 'active');
  ALTER TABLE jobs ADD COLUMN flow_id TEXT;
  ALTER TABLE jobs ADD COLUMN flow_key TEXT;
  ALTER TABLE jobs ADD COLUMN terminated_by TEXT;
  CREATE UNIQUE INDEX idx_jobs_flow ON jobs (flow_id, flow_key) WHERE flow_id IS NOT NULL;
  CREATE INDEX idx_jobs_terminated_by ON jobs (terminated_by) WHERE terminated_by IS NOT NULL;
  CREATE TABLE job_dependencies (
    child_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    parent_id TEXT NOT NULL,
    on_failure TEXT NOT NULL DEFAULT 'fail' CHECK (on_failure IN ('fail', 'ignore', 'continue')),
    PRIMARY KEY (child_id, parent_id),
    CHECK (child_id <> parent_id)
  ) WITHOUT ROWID;
  CREATE INDEX idx_job_deps_parent ON job_dependencies (parent_id, child_id);
  -- A flow's verdict, recorded once by the transition that decides it (the primary key makes a
  -- second one impossible), and the outbox webhooks are delivered from: dispatched_at is set
  -- by the one dispatcher that claims it.
  CREATE TABLE flow_events (
    flow_id TEXT PRIMARY KEY,
    event TEXT NOT NULL CHECK (event IN ('flow.completed', 'flow.failed')),
    reason TEXT CHECK (reason IN ('dead', 'cancelled')),
    job_id TEXT,
    at INTEGER NOT NULL,
    dispatched_at INTEGER
  );
  CREATE INDEX idx_flow_events_pending ON flow_events (at) WHERE dispatched_at IS NULL;
  `,
  // 10 - the event log (outbox): every change records its events in its own transaction
  //
  // position is the order events are read in: the order they committed, never reused. SQLite's
  // single writer assigns it on insert, and it is the row id (id = position, checked): the rowid
  // is the table's only index, since every index is one more page written by every commit.
  // (PostgreSQL assigns positions after commit, so there they are a column of their own with a
  // unique index; the schema is otherwise the same.) uid is the public id (random; nothing looks
  // events up by it, so it has no index). job_id has no foreign key: an event outlives its job
  // (retention) until it has been handled.
  // event_sequence: PostgreSQL's counter of positions given; here only a high-water mark, saved by
  // a trigger when the newest event is deleted (however it is deleted), so that its position is
  // never given again (one row, created when needed, so that an empty database stays empty for
  // import). Nothing on the write path touches it. event_consumers
  // remembers how far each reader of the log has got.
  `
  CREATE TABLE events (
    id INTEGER PRIMARY KEY,
    position INTEGER CHECK (position = id),
    uid TEXT NOT NULL,
    type TEXT NOT NULL,
    job_id TEXT,
    queue TEXT,
    flow_id TEXT,
    order_key TEXT NOT NULL,
    data TEXT NOT NULL,
    traceparent TEXT,
    at INTEGER NOT NULL
  );
  CREATE TABLE event_sequence (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    last_position INTEGER NOT NULL
  );
  CREATE TRIGGER events_high_water BEFORE DELETE ON events
    WHEN old.id = (SELECT max(id) FROM events)
  BEGIN
    INSERT INTO event_sequence (id, last_position) VALUES (1, old.id)
      ON CONFLICT (id) DO UPDATE SET last_position = max(last_position, excluded.last_position);
  END;
  CREATE TABLE event_consumers (
    name TEXT PRIMARY KEY,
    position INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
  );
  ALTER TABLE jobs ADD COLUMN traceparent TEXT;
  ALTER TABLE webhook_deliveries ADD COLUMN event_uid TEXT;
  ALTER TABLE webhook_deliveries ADD COLUMN order_key TEXT;
  ALTER TABLE webhook_deliveries ADD COLUMN seq INTEGER;
  ALTER TABLE webhook_deliveries ADD COLUMN lease_token TEXT;
  ALTER TABLE webhook_deliveries ADD COLUMN lease_expires_at INTEGER;
  ALTER TABLE webhook_deliveries ADD COLUMN traceparent TEXT;
  -- Metrics folded from the event log (src/metrics/fold.ts), the same for every process: a
  -- counter's value (le ''), or a histogram's bucket count (le: the bucket's bound, or '+Inf'), sum
  -- ('sum') or count ('count'). queue is the queue label ('' for none); labels the others.
  CREATE TABLE metric_samples (
    name TEXT NOT NULL,
    queue TEXT NOT NULL,
    labels TEXT NOT NULL,
    le TEXT NOT NULL,
    value REAL NOT NULL,
    PRIMARY KEY (name, queue, labels, le)
  );
  CREATE INDEX idx_deliveries_order ON webhook_deliveries (webhook_id, order_key, seq) WHERE status = 'pending';
  -- Flow verdicts no webhook dispatcher had delivered yet: into the log, from which they are now
  -- delivered like every event (and marked dispatched, so nothing delivers them the old way). The
  -- counter row only if there is one, so that an empty database stays empty (for import).
  INSERT INTO events (id, position, uid, type, job_id, queue, flow_id, order_key, data, traceparent, at)
    SELECT row_number() OVER (ORDER BY at, flow_id), row_number() OVER (ORDER BY at, flow_id), lower(hex(randomblob(16))), event, job_id, NULL, flow_id, 'flow:' || flow_id,
           json_object('flowId', flow_id, 'event', event, 'reason', reason, 'jobId', job_id, 'at', at), NULL, at
      FROM flow_events WHERE dispatched_at IS NULL;
  INSERT INTO event_sequence (id, last_position) SELECT 1, n FROM (SELECT count(*) AS n FROM events) WHERE n > 0;
  UPDATE flow_events SET dispatched_at = at WHERE dispatched_at IS NULL;
  -- Only the old way of delivering verdicts looked for undelivered ones.
  DROP INDEX idx_flow_events_pending;
  `,
];

const NAMES = [
  "jobs",
  "queues",
  "unique keys and job history",
  "schedules",
  "webhooks",
  "api tokens",
  "pending webhook deliveries index",
  "one unfinished job per unique key",
  "job dependencies and flows",
  "event log",
];

/** MIGRATIONS as the runner takes them, read at call time (tests append to MIGRATIONS). */
export function sqliteMigrations(): Migration[] {
  return defineMigrations(MIGRATIONS.map((sql, i) => ({ version: i + 1, name: NAMES[i] ?? `migration ${i + 1}`, sql })));
}

/** Where the runner records applied migrations. Not a migration itself: the runner creates it. */
export const SQLITE_SCHEMA_MIGRATIONS = `
  CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    checksum TEXT NOT NULL,
    -- ms since the epoch; NULL for a migration applied before this table existed
    applied_at INTEGER
  )`;
