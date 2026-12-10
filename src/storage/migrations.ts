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
  // 10 - API token expiry and rotation, webhook secret rotation
  // expires_at: a token is refused from this time on (NULL: never expires). replaced_by: the id
  // of the token that a rotation replaced it with; set once, which is what makes two rotations of
  // one token at the same moment produce one new token, not two. previous_secret: the secret a
  // rotation replaced, still used to sign (next to the new one) until previous_secret_expires_at.
  // Columns are appended in the same order as PostgreSQL's migration 10 (export/import relies on it).
  `
  ALTER TABLE api_tokens ADD COLUMN expires_at INTEGER;
  ALTER TABLE api_tokens ADD COLUMN replaced_by TEXT;
  ALTER TABLE webhooks ADD COLUMN previous_secret TEXT;
  ALTER TABLE webhooks ADD COLUMN previous_secret_expires_at INTEGER;
  `,
  // 11 - tenants
  // Every tenant-scoped table gets tenant_id, and every existing row goes to the 'default' tenant.
  // job_events and webhook_deliveries don't: each row belongs to its job or webhook (a foreign key,
  // ON DELETE CASCADE), whose tenant never changes, and they are only read and written through it.
  //
  // jobs, job_dependencies, webhooks, flow_events and api_tokens are NOT rebuilt: rebuilding jobs or
  // webhooks (create, copy, drop, rename) inside this transaction would fire the ON DELETE CASCADE
  // of job_events and webhook_deliveries (PRAGMA foreign_keys can't be turned off inside a
  // transaction), deleting them. So the column is added in place, with the default '' (SQLite can't
  // add a NOT NULL column without a default, nor drop a default later), backfilled, and guarded by
  // triggers: an insert that leaves tenant_id empty is refused, as PostgreSQL's NOT NULL without a
  // default refuses a missing one, and so is any change of a row's tenant. queues and schedules
  // are small and nothing references them: they are rebuilt, for their new keys (tenant_id, name).
  // tenant_id is the last column everywhere, as PostgreSQL's ADD COLUMN puts it (export/import
  // compares column lists).
  //
  // (Edited before it shipped: the fair-share indexes, system_tokens, quotas, audit_log, the
  // usage indexes, the audit log's delete guard and the dependency edges' tenant guard were added. A database migrated with an earlier draft is refused by its
  // checksum; recreate it.)
  `
  CREATE TABLE tenants (
    id TEXT NOT NULL PRIMARY KEY
      CHECK (length(id) BETWEEN 1 AND 63 AND id GLOB '[a-z0-9]*' AND id NOT GLOB '*[^a-z0-9_-]*'),
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    -- Quotas: NULL is unlimited. Only system tokens (and the CLI) change them.
    max_unfinished_jobs INTEGER CHECK (max_unfinished_jobs >= 0),
    max_schedules INTEGER CHECK (max_schedules >= 0),
    max_webhooks INTEGER CHECK (max_webhooks >= 0),
    max_tokens INTEGER CHECK (max_tokens >= 0),
    max_enqueue_per_minute INTEGER CHECK (max_enqueue_per_minute >= 0)
  );
  INSERT INTO tenants (id, name, status, created_at, updated_at)
    VALUES ('default', 'Default', 'active', CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER), CAST(ROUND((julianday('now') - 2440587.5) * 86400000) AS INTEGER));

  -- Who did what (token and tenant changes, webhooks, schedules, queue pauses), written in the
  -- same transaction as the change. Ids, never secrets or bodies. Append-only: a trigger refuses
  -- any update; rows leave only through the retention sweep.
  CREATE TABLE audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    actor_kind TEXT NOT NULL CHECK (actor_kind IN ('tenant', 'system', 'cli', 'library')),
    token_id TEXT,
    action TEXT NOT NULL,
    target_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    request_id TEXT
  );
  CREATE INDEX idx_audit_tenant ON audit_log (tenant_id, id);
  CREATE INDEX idx_audit_at ON audit_log (at, id);
  CREATE TRIGGER audit_log_append_only BEFORE UPDATE ON audit_log
    BEGIN SELECT RAISE(ABORT, 'audit_log is append-only'); END;
  -- Deletes only by retention: the sweep first moves the cutoff forward (it never moves back), then
  -- deletes entries older than it. Any other delete of an entry at or after the cutoff is refused.
  CREATE TABLE audit_retention (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    cutoff INTEGER NOT NULL
  );
  INSERT INTO audit_retention (id, cutoff) VALUES (1, 0);
  CREATE TRIGGER audit_log_delete_retained BEFORE DELETE ON audit_log
    WHEN OLD.at >= (SELECT cutoff FROM audit_retention WHERE id = 1)
    BEGIN SELECT RAISE(ABORT, 'audit_log entries are deleted only by retention, once older than its cutoff'); END;
  CREATE TRIGGER audit_retention_forward BEFORE UPDATE ON audit_retention
    WHEN NEW.cutoff < OLD.cutoff OR NEW.id IS NOT OLD.id
    BEGIN SELECT RAISE(ABORT, 'the audit retention cutoff only moves forward'); END;
  CREATE TRIGGER audit_retention_kept BEFORE DELETE ON audit_retention
    BEGIN SELECT RAISE(ABORT, 'the audit retention cutoff can not be deleted'); END;

  -- System-admin tokens: they manage tenants and mint tenant tokens, and belong to no tenant (so
  -- they can't be used for any tenant's jobs). Created only by the CLI.
  CREATE TABLE system_tokens (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    hash TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    last_used_at INTEGER,
    revoked_at INTEGER,
    expires_at INTEGER
  );

  ALTER TABLE jobs ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
  UPDATE jobs SET tenant_id = 'default';
  ALTER TABLE job_dependencies ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
  UPDATE job_dependencies SET tenant_id = 'default';
  ALTER TABLE webhooks ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
  UPDATE webhooks SET tenant_id = 'default';
  ALTER TABLE flow_events ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
  UPDATE flow_events SET tenant_id = 'default';
  ALTER TABLE api_tokens ADD COLUMN tenant_id TEXT NOT NULL DEFAULT '';
  UPDATE api_tokens SET tenant_id = 'default';

  ALTER TABLE queues RENAME TO queues_v10;
  CREATE TABLE queues (
    name TEXT NOT NULL,
    paused INTEGER NOT NULL DEFAULT 0,
    concurrency INTEGER NOT NULL DEFAULT 0,
    rate_limit_max INTEGER NOT NULL DEFAULT 0,
    rate_limit_interval_ms INTEGER NOT NULL DEFAULT 0,
    default_max_attempts INTEGER NOT NULL DEFAULT 3,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL,
    PRIMARY KEY (tenant_id, name)
  );
  INSERT INTO queues (name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, tenant_id)
    SELECT name, paused, concurrency, rate_limit_max, rate_limit_interval_ms, default_max_attempts, created_at, updated_at, 'default' FROM queues_v10;
  DROP TABLE queues_v10;

  ALTER TABLE schedules RENAME TO schedules_v10;
  CREATE TABLE schedules (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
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
    updated_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL,
    UNIQUE (tenant_id, name)
  );
  INSERT INTO schedules (id, name, queue, job_name, payload, cron, timezone, enabled, overlap, next_run_at, last_run_at, last_job_id, created_at, updated_at, tenant_id)
    SELECT id, name, queue, job_name, payload, cron, timezone, enabled, overlap, next_run_at, last_run_at, last_job_id, created_at, updated_at, 'default'
      FROM schedules_v10;
  DROP TABLE schedules_v10;
  CREATE INDEX idx_schedules_due ON schedules (enabled, next_run_at);

  CREATE TRIGGER jobs_tenant_required BEFORE INSERT ON jobs WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'jobs.tenant_id is required'); END;
  CREATE TRIGGER jobs_tenant_immutable BEFORE UPDATE OF tenant_id ON jobs WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'jobs.tenant_id can not change'); END;
  CREATE TRIGGER job_dependencies_tenant_required BEFORE INSERT ON job_dependencies WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'job_dependencies.tenant_id is required'); END;
  CREATE TRIGGER job_dependencies_tenant_immutable BEFORE UPDATE OF tenant_id ON job_dependencies WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'job_dependencies.tenant_id can not change'); END;
  CREATE TRIGGER queues_tenant_required BEFORE INSERT ON queues WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'queues.tenant_id is required'); END;
  CREATE TRIGGER queues_tenant_immutable BEFORE UPDATE OF tenant_id ON queues WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'queues.tenant_id can not change'); END;
  CREATE TRIGGER schedules_tenant_required BEFORE INSERT ON schedules WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'schedules.tenant_id is required'); END;
  CREATE TRIGGER schedules_tenant_immutable BEFORE UPDATE OF tenant_id ON schedules WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'schedules.tenant_id can not change'); END;
  CREATE TRIGGER webhooks_tenant_required BEFORE INSERT ON webhooks WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'webhooks.tenant_id is required'); END;
  CREATE TRIGGER webhooks_tenant_immutable BEFORE UPDATE OF tenant_id ON webhooks WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'webhooks.tenant_id can not change'); END;
  CREATE TRIGGER flow_events_tenant_required BEFORE INSERT ON flow_events WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'flow_events.tenant_id is required'); END;
  CREATE TRIGGER flow_events_tenant_immutable BEFORE UPDATE OF tenant_id ON flow_events WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'flow_events.tenant_id can not change'); END;
  CREATE TRIGGER api_tokens_tenant_required BEFORE INSERT ON api_tokens WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'api_tokens.tenant_id is required'); END;
  CREATE TRIGGER api_tokens_tenant_immutable BEFORE UPDATE OF tenant_id ON api_tokens WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'api_tokens.tenant_id can not change'); END;
  -- A dependency edge joins two jobs of its own tenant (the store checks it too; this is the
  -- database's own guard). A parent that doesn't exist passes: edges outlive their parents. A
  -- missing tenant is left to the "required" trigger, which says so.
  CREATE TRIGGER job_dependencies_same_tenant BEFORE INSERT ON job_dependencies
    WHEN NEW.tenant_id <> '' AND EXISTS (SELECT 1 FROM jobs WHERE id IN (NEW.child_id, NEW.parent_id) AND tenant_id <> NEW.tenant_id)
    BEGIN SELECT RAISE(ABORT, 'job_dependencies: a dependency edge can not cross tenants'); END;
  CREATE TRIGGER job_dependencies_same_tenant_update BEFORE UPDATE OF child_id, parent_id ON job_dependencies
    WHEN NEW.tenant_id <> '' AND EXISTS (SELECT 1 FROM jobs WHERE id IN (NEW.child_id, NEW.parent_id) AND tenant_id <> NEW.tenant_id)
    BEGIN SELECT RAISE(ABORT, 'job_dependencies: a dependency edge can not cross tenants'); END;

  -- Claims, unique keys and listing look within one tenant: tenant_id first.
  DROP INDEX idx_jobs_claim;
  CREATE INDEX idx_jobs_claim ON jobs (tenant_id, queue, state, priority DESC, run_at, id);
  DROP INDEX idx_jobs_unique;
  CREATE INDEX idx_jobs_unique ON jobs (tenant_id, queue, unique_key);
  DROP INDEX idx_jobs_unique_unfinished;
  CREATE UNIQUE INDEX idx_jobs_unique_unfinished ON jobs (tenant_id, queue, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('blocked', 'delayed', 'waiting', 'active');
  CREATE INDEX idx_jobs_tenant ON jobs (tenant_id, id);
  -- Promotion and retention take a fair share per tenant: one tenant's due or finished jobs.
  CREATE INDEX idx_jobs_delayed ON jobs (tenant_id, run_at, id) WHERE state = 'delayed';
  CREATE INDEX idx_jobs_finished ON jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled');
  -- Quotas and usage count within a tenant through these (never a scan of the table).
  CREATE INDEX idx_jobs_unfinished ON jobs (tenant_id) WHERE state IN ('blocked', 'delayed', 'waiting', 'active');
  CREATE INDEX idx_jobs_created ON jobs (tenant_id, created_at);
  CREATE INDEX idx_webhooks_tenant ON webhooks (tenant_id);
  CREATE INDEX idx_api_tokens_tenant ON api_tokens (tenant_id);
  `,
  // 12 - the event log (outbox): every change records its events in its own transaction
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
  //
  // Tenants: an event carries the tenant it is about (tenant_id, last, like everywhere), never
  // empty and never changed (a trigger), and every read of the log for a tenant filters on it. A
  // consumer belongs to a tenant too (its key is (tenant_id, name)): a tenant's consumer is handed
  // that tenant's events only; the empty tenant_id is a system consumer (the metrics folder),
  // which reads every tenant's. Folded metric samples are kept per tenant.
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
    at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> '')
  );
  CREATE TRIGGER events_tenant_immutable BEFORE UPDATE OF tenant_id ON events WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'events.tenant_id can not change'); END;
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
    name TEXT NOT NULL,
    position INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL,
    PRIMARY KEY (tenant_id, name)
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
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    name TEXT NOT NULL,
    queue TEXT NOT NULL,
    labels TEXT NOT NULL,
    le TEXT NOT NULL,
    value REAL NOT NULL,
    PRIMARY KEY (tenant_id, name, queue, labels, le)
  );
  CREATE INDEX idx_deliveries_order ON webhook_deliveries (webhook_id, order_key, seq) WHERE status = 'pending';
  -- Flow verdicts no webhook dispatcher had delivered yet: into the log, from which they are now
  -- delivered like every event (and marked dispatched, so nothing delivers them the old way). The
  -- counter row only if there is one, so that an empty database stays empty (for import).
  INSERT INTO events (id, position, uid, type, job_id, queue, flow_id, order_key, data, traceparent, at, tenant_id)
    SELECT row_number() OVER (ORDER BY at, flow_id), row_number() OVER (ORDER BY at, flow_id), lower(hex(randomblob(16))), event, job_id, NULL, flow_id, 'flow:' || flow_id,
           json_object('tenantId', tenant_id, 'flowId', flow_id, 'event', event, 'reason', reason, 'jobId', job_id, 'at', at), NULL, at, tenant_id
      FROM flow_events WHERE dispatched_at IS NULL;
  INSERT INTO event_sequence (id, last_position) SELECT 1, n FROM (SELECT count(*) AS n FROM events) WHERE n > 0;
  UPDATE flow_events SET dispatched_at = at WHERE dispatched_at IS NULL;
  -- Only the old way of delivering verdicts looked for undelivered ones.
  DROP INDEX idx_flow_events_pending;
  `,
  // 13 - cluster-wide rate limits (docs/fairness.md)
  //
  // A rate-limited queue's token bucket, shared by every process: claimNext reads it and takes a
  // token in its own transaction. No row is a full bucket; the first claim that takes a token
  // creates it. tokens is fractional and refills as it is read (never by a sweep), from the
  // queue's current rate_limit_max and rate_limit_interval_ms. Runtime state, not settings: not
  // exported, not audited, no events.
  `
  CREATE TABLE rate_limit_buckets (
    queue TEXT NOT NULL,
    tokens REAL NOT NULL,
    refilled_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    PRIMARY KEY (tenant_id, queue)
  );
  `,
  // 14 - job groups and fair claiming (docs/fairness.md)
  //
  // group_key: the job's group within its queue ('' = none). The claim index gets it after state,
  // so that within a queue each group's waiting jobs are in claim order: a claim on a queue
  // without groups reads it with group_key = '' exactly as before, and a claim on a grouped queue
  // finds each group's next job with one probe. job_groups: the order in which a queue's groups
  // were served (turn, counting up per queue), written only by claims on grouped queues.
  `
  ALTER TABLE jobs ADD COLUMN group_key TEXT NOT NULL DEFAULT '';
  DROP INDEX idx_jobs_claim;
  CREATE INDEX idx_jobs_claim ON jobs (tenant_id, queue, state, group_key, priority DESC, run_at, id);
  CREATE TABLE job_groups (
    queue TEXT NOT NULL,
    group_key TEXT NOT NULL,
    turn INTEGER NOT NULL,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    PRIMARY KEY (tenant_id, queue, group_key)
  );
  CREATE INDEX idx_job_groups_turn ON job_groups (tenant_id, queue, turn);
  `,
  // 15 - per-group limits (docs/fairness.md)
  //
  // A queue's limits for each of its groups (0 = none): jobs of one group running at once, and a
  // token bucket per group. The group's bucket is kept in its job_groups row, next to its turn
  // (tokens and refilled_at NULL: a full bucket), with served_at, when it was last served. How
  // many of a group's jobs are running is counted from the jobs (the claim index has state, then
  // group_key), never kept.
  `
  ALTER TABLE queues ADD COLUMN group_concurrency INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE queues ADD COLUMN group_rate_limit_max INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE queues ADD COLUMN group_rate_limit_interval_ms INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_groups ADD COLUMN served_at INTEGER;
  ALTER TABLE job_groups ADD COLUMN tokens REAL;
  ALTER TABLE job_groups ADD COLUMN refilled_at INTEGER;
  `,
  // 16 - priority aging (docs/fairness.md): how long a job waits before it counts as the highest
  // priority in its group (0 = off). No index: the claim finds aged jobs through the claim index.
  `
  ALTER TABLE queues ADD COLUMN aging_ms INTEGER NOT NULL DEFAULT 0;
  `,
  // 17 - what a queue.update changed, in its audit entry (JSON: each changed setting's old and new
  // value, {"concurrency": {"from": 0, "to": 5}}; NULL for every other entry). Settings are not
  // secrets: the audit log still holds ids and these values, never secrets or bodies.
  `
  ALTER TABLE audit_log ADD COLUMN changes TEXT;
  `,
  // 18: per-queue retention (docs/retention.md). Each limit is NULL unless the queue sets it (NULL
  // falls back to the global setting). The index lets a retention pass list each (tenant, queue,
  // state) group of finished jobs with one seek per group, and take a group's oldest by range.
  `
  ALTER TABLE queues ADD COLUMN completed_max_age_ms INTEGER;
  ALTER TABLE queues ADD COLUMN cancelled_max_age_ms INTEGER;
  ALTER TABLE queues ADD COLUMN dead_max_age_ms INTEGER;
  ALTER TABLE queues ADD COLUMN completed_max_count INTEGER;
  ALTER TABLE queues ADD COLUMN cancelled_max_count INTEGER;
  ALTER TABLE queues ADD COLUMN dead_max_count INTEGER;
  CREATE INDEX idx_jobs_retention ON jobs (tenant_id, queue, state, finished_at, id) WHERE state IN ('completed', 'cancelled', 'dead');
  `,
  // 19: the job archive (docs/retention.md). A queue with archive = 1 has its expired jobs copied
  // here by the retention pass, in the transaction that deletes them. The whole job row (the jobs
  // columns, by the same names), the dependency edges it had as a child (JSON: they go with the job
  // and come back with a restore), when and why it was archived. Like every tenant's row, it never
  // changes tenant. (archive is 0/1 on both backends.)
  `
  ALTER TABLE queues ADD COLUMN archive INTEGER NOT NULL DEFAULT 0 CHECK (archive IN (0, 1));
  CREATE TABLE job_archive (
    id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    name TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('completed', 'cancelled', 'dead')),
    priority INTEGER NOT NULL,
    attempts INTEGER NOT NULL,
    max_attempts INTEGER NOT NULL,
    backoff TEXT,
    timeout_ms INTEGER NOT NULL,
    run_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    started_at INTEGER,
    finished_at INTEGER,
    worker_id TEXT,
    lease_token TEXT,
    lease_expires_at INTEGER,
    progress REAL NOT NULL,
    result TEXT,
    last_error TEXT,
    unique_key TEXT,
    schedule_id TEXT,
    flow_id TEXT,
    flow_key TEXT,
    terminated_by TEXT,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    traceparent TEXT,
    group_key TEXT NOT NULL DEFAULT '',
    dependencies TEXT NOT NULL DEFAULT '[]',
    archived_at INTEGER NOT NULL,
    archive_reason TEXT NOT NULL CHECK (archive_reason IN ('age', 'count'))
  );
  CREATE TRIGGER job_archive_tenant_immutable BEFORE UPDATE OF tenant_id ON job_archive WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'job_archive.tenant_id can not change'); END;
  CREATE INDEX idx_job_archive_queue ON job_archive (tenant_id, queue, archived_at, id);
  `,
  // 20: what an audited action did, for the ones that do more than change one thing (a retention
  // pass's summary, a replay, a purge): JSON, NULL for every other action (and existing entries).
  // The audit log stays append-only: the column is written with the entry, never after.
  `
  ALTER TABLE audit_log ADD COLUMN details TEXT;
  `,
  // 21 - batches
  //
  // A batch is jobs submitted as one unit. Its per-state counts are moved by the store in the same
  // transaction as every change of one of its jobs (see batchMovesFor in shared.ts), so reading a
  // batch reads this one row, never its jobs; a count that would go below zero is refused (CHECK),
  // which turns a bookkeeping mistake into a rolled-back transaction instead of a wrong count.
  // closed_at: when jobs could no longer be added; finished_at: when it last finished;
  // cancelled_at: when it was cancelled as a whole, since it last started running. callback:
  // the job to enqueue each time it finishes (JSON: queue, name, data, maxAttempts, backoff), or
  // NULL. A job's batch never changes, and is of the job's own tenant (triggers, like
  // job_dependencies').
  `
  CREATE TABLE batches (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    metadata TEXT NOT NULL DEFAULT 'null',
    state TEXT NOT NULL CHECK (state IN ('open', 'running', 'completed', 'failed', 'cancelled')),
    jobs_blocked INTEGER NOT NULL DEFAULT 0 CHECK (jobs_blocked >= 0),
    jobs_delayed INTEGER NOT NULL DEFAULT 0 CHECK (jobs_delayed >= 0),
    jobs_waiting INTEGER NOT NULL DEFAULT 0 CHECK (jobs_waiting >= 0),
    jobs_active INTEGER NOT NULL DEFAULT 0 CHECK (jobs_active >= 0),
    jobs_completed INTEGER NOT NULL DEFAULT 0 CHECK (jobs_completed >= 0),
    jobs_dead INTEGER NOT NULL DEFAULT 0 CHECK (jobs_dead >= 0),
    jobs_cancelled INTEGER NOT NULL DEFAULT 0 CHECK (jobs_cancelled >= 0),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    closed_at INTEGER,
    finished_at INTEGER,
    cancelled_at INTEGER,
    callback TEXT,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> '')
  );
  CREATE INDEX idx_batches_tenant ON batches (tenant_id, id);
  CREATE TRIGGER batches_tenant_immutable BEFORE UPDATE OF tenant_id ON batches WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'batches.tenant_id can not change'); END;
  ALTER TABLE jobs ADD COLUMN batch_id TEXT REFERENCES batches(id);
  CREATE INDEX idx_jobs_batch ON jobs (tenant_id, batch_id, id) WHERE batch_id IS NOT NULL;
  CREATE TRIGGER jobs_batch_same_tenant BEFORE INSERT ON jobs
    WHEN NEW.batch_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM batches WHERE id = NEW.batch_id AND tenant_id = NEW.tenant_id)
    BEGIN SELECT RAISE(ABORT, 'jobs: a job and its batch must be of the same tenant'); END;
  CREATE TRIGGER jobs_batch_immutable BEFORE UPDATE OF batch_id ON jobs WHEN NEW.batch_id IS NOT OLD.batch_id
    BEGIN SELECT RAISE(ABORT, 'jobs.batch_id can not change'); END;
  -- The batch quotas (NULL: the deployment's default), and the open batches they count, by index.
  ALTER TABLE tenants ADD COLUMN max_open_batches INTEGER CHECK (max_open_batches >= 0);
  ALTER TABLE tenants ADD COLUMN max_jobs_per_batch INTEGER CHECK (max_jobs_per_batch >= 0);
  CREATE INDEX idx_batches_unfinished ON batches (tenant_id) WHERE state IN ('open', 'running');
  -- Retention finds a tenant's finished batches by when they finished.
  CREATE INDEX idx_batches_finished ON batches (tenant_id, finished_at, id) WHERE state IN ('completed', 'failed', 'cancelled');
  -- An archived job keeps the batch it belonged to (archive and restore carry it).
  ALTER TABLE job_archive ADD COLUMN batch_id TEXT;
  `,
  // 22 - the worker registry, and labels a job requires of the worker that claims it
  //
  // workers: one row per worker a tenant has registered, keyed (tenant_id, id), id being the
  // worker id it claims with. labels and queues are JSON arrays (labels sorted, no duplicates).
  // state: active, draining, or stale (no heartbeat within the timeout; set by a single conditional
  // UPDATE, never by a read followed by a write). tenant_id is last, never empty (a CHECK, as on
  // the event log's tables), and part of the key, so no statement has a reason to change it.
  //
  // jobs.required_labels: NULL when a job requires no labels (every job until now), otherwise a
  // JSON array of labels the claiming worker must all have (in its workers row). The claim index
  // is rebuilt (after the fairness migration's: it keeps group_key) with the column last, so the claim's pick still reads only the index (it was a
  // covering index, and the pick now also looks at required_labels). Rebuilding it reads the
  // whole jobs table once, under the migration's write lock.
  `
  CREATE TABLE workers (
    id TEXT NOT NULL,
    labels TEXT NOT NULL,
    queues TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'draining', 'stale')),
    registered_at INTEGER NOT NULL,
    last_heartbeat_at INTEGER NOT NULL,
    state_changed_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    PRIMARY KEY (tenant_id, id)
  );
  ALTER TABLE jobs ADD COLUMN required_labels TEXT;
  DROP INDEX idx_jobs_claim;
  CREATE INDEX idx_jobs_claim ON jobs (tenant_id, queue, state, group_key, priority DESC, run_at, id, required_labels);
  -- An archived job keeps its labels (archive and restore carry them).
  ALTER TABLE job_archive ADD COLUMN required_labels TEXT;
  `,
  // 23 - finding stale workers and their running jobs without scanning tables
  //
  // The stale sweep (releaseStaleWorkers) looks for workers whose heartbeat is overdue, among
  // those not yet stale (stale ones pile up until they register again), and for the running jobs
  // of stale workers. Both are partial indexes: only rows the sweep can act on are in them. The
  // jobs index has the id too, so the sweep's pick of running jobs reads the index only.
  `
  CREATE INDEX idx_workers_heartbeat ON workers (tenant_id, last_heartbeat_at) WHERE state <> 'stale';
  CREATE INDEX idx_jobs_worker ON jobs (tenant_id, worker_id, id) WHERE state = 'active';
  `,
  // 24 - draining workers, and finding jobs no worker can run
  //
  // workers.state gains 'left' (a drained worker) and workers.drain_deadline (when a draining
  // worker's running jobs are handed over; NULL: not draining, or no deadline). SQLite can't change
  // a CHECK constraint, so the table is rebuilt (it is small, and nothing references it), with the
  // new column after tenant_id, where PostgreSQL's ADD COLUMN puts it. The heartbeat index is
  // recreated for the workers that can still go stale (active and draining: not left ones).
  // idx_jobs_labelled holds the waiting jobs that require labels: the only jobs that can be
  // unroutable (listUnroutableJobs), newest first within a tenant.
  `
  ALTER TABLE workers RENAME TO workers_v14;
  CREATE TABLE workers (
    id TEXT NOT NULL,
    labels TEXT NOT NULL,
    queues TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('active', 'draining', 'stale', 'left')),
    registered_at INTEGER NOT NULL,
    last_heartbeat_at INTEGER NOT NULL,
    state_changed_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    drain_deadline INTEGER,
    PRIMARY KEY (tenant_id, id)
  );
  INSERT INTO workers (id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id, drain_deadline)
    SELECT id, labels, queues, state, registered_at, last_heartbeat_at, state_changed_at, tenant_id, NULL FROM workers_v14;
  DROP TABLE workers_v14;
  CREATE INDEX idx_workers_heartbeat ON workers (tenant_id, last_heartbeat_at) WHERE state IN ('active', 'draining');
  CREATE INDEX idx_jobs_labelled ON jobs (tenant_id, id) WHERE state = 'waiting' AND required_labels IS NOT NULL;
  `,
  // 25 - what a worker says about itself when it registers (all optional, NULL when not given):
  // a display name, its software version, its host and how many jobs it runs at once.
  `
  ALTER TABLE workers ADD COLUMN name TEXT;
  ALTER TABLE workers ADD COLUMN version TEXT;
  ALTER TABLE workers ADD COLUMN host TEXT;
  ALTER TABLE workers ADD COLUMN concurrency INTEGER;
  `,
  // 26 - two tenant quotas for workers: how many may be active or draining, and how many labels a
  // job may require. NULL: the deployment's default (the config), unlike the other quotas, where
  // NULL is unlimited. A job holds at most 32 labels whatever the quota (the store's own limit).
  `
  ALTER TABLE tenants ADD COLUMN max_workers INTEGER CHECK (max_workers >= 0);
  ALTER TABLE tenants ADD COLUMN max_labels_per_job INTEGER CHECK (max_labels_per_job BETWEEN 0 AND 32);
  `,
  // 27 - worker rows that pile up: stale and left workers stay until retention removes them (old
  // enough, running nothing), and a tenant may have many. So what reads workers goes through an
  // index of the rows it can need: the active ones (which jobs can be run: the unroutable view),
  // and the stale and left ones by state and age (retention, and their counts).
  `
  CREATE INDEX idx_workers_active ON workers (tenant_id, id) WHERE state = 'active';
  CREATE INDEX idx_workers_gone ON workers (tenant_id, state, state_changed_at) WHERE state IN ('stale', 'left');
  `,
  // 28 - the worker list by state (GET /v1/workers?state=...): a page of one state's workers, by
  // id, reads only that page, however many workers of other states come before it in id order
  // (without it, a page of the few stale workers among many that have left walked them all).
  `
  CREATE INDEX idx_workers_state ON workers (tenant_id, state, id);
  `,
  // 29 - job deadlines (expiry)
  //
  // expires_at: no attempt of the job starts at or after it (NULL: no deadline). The claim checks
  // it in its own statements; the expiry sweep finds a tenant's overdue jobs through
  // idx_jobs_expiring, which holds only jobs that have a deadline and could still be claimed, so
  // it stays small and the sweep never scans the table. expire_after_ms: a relative deadline, from
  // which every transition that makes the job runnable sets expires_at (NULL: the deadline, if
  // any, is absolute). queues.default_expire_after_ms: the relative deadline of jobs enqueued
  // without their own (0: none), copied onto each job. idx_jobs_expired counts a tenant's expired
  // jobs for its usage (like idx_jobs_unfinished). Existing jobs have no deadline, so the new
  // indexes start empty. (The old and new values a deadline change records go to audit_log.details,
  // which migration 20 added.) A new job state, expired, is also counted by batches
  // (batches.jobs_expired) and kept by retention: idx_jobs_retention and idx_jobs_finished cover
  // it (an index can't be altered: dropped and created again, which reads the table once).
  // Appended last, as PostgreSQL's migration 29 does (export/import compares column lists).
  `
  ALTER TABLE jobs ADD COLUMN expires_at INTEGER;
  ALTER TABLE jobs ADD COLUMN expire_after_ms INTEGER;
  ALTER TABLE queues ADD COLUMN default_expire_after_ms INTEGER NOT NULL DEFAULT 0;
  CREATE INDEX idx_jobs_expiring ON jobs (tenant_id, expires_at, id) WHERE state IN ('waiting', 'delayed') AND expires_at IS NOT NULL;
  CREATE INDEX idx_jobs_expired ON jobs (tenant_id) WHERE state = 'expired';
  -- Retention deletes expired jobs: its indexes cover them.
  DROP INDEX idx_jobs_finished;
  CREATE INDEX idx_jobs_finished ON jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled', 'expired');
  DROP INDEX idx_jobs_retention;
  CREATE INDEX idx_jobs_retention ON jobs (tenant_id, queue, state, finished_at, id) WHERE state IN ('completed', 'cancelled', 'dead', 'expired');
  ALTER TABLE batches ADD COLUMN jobs_expired INTEGER NOT NULL DEFAULT 0 CHECK (jobs_expired >= 0);
  `,
  // 30 - concurrency groups (docs/concurrency-groups.md)
  //
  // jobs.concurrency_key puts a job in a group of its queue; NULL (every existing job) is no group.
  // A job counts against its group while it is active: that is read from the jobs themselves,
  // never kept in a counter, so nothing can drift. idx_jobs_concurrency_active holds only active jobs
  // that have a key, so jobs without one add nothing to it.
  // group_limits holds a group's limit, per tenant, queue and key; a group without a row has none.
  // It is a new table, so tenant_id is NOT NULL without a default; an empty one is refused by a
  // trigger, and so is a change of a row's tenant (as for the tables of migration 11). tenant_id is
  // the last column, as everywhere.
  `
  ALTER TABLE jobs ADD COLUMN concurrency_key TEXT;
  CREATE INDEX idx_jobs_concurrency_active ON jobs (tenant_id, queue, concurrency_key)
    WHERE state = 'active' AND concurrency_key IS NOT NULL;
  CREATE TABLE group_limits (
    queue TEXT NOT NULL,
    concurrency_key TEXT NOT NULL CHECK (concurrency_key <> ''),
    max_active INTEGER NOT NULL CHECK (max_active >= 1),
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    tenant_id TEXT NOT NULL,
    PRIMARY KEY (tenant_id, queue, concurrency_key)
  );
  CREATE TRIGGER group_limits_tenant_required BEFORE INSERT ON group_limits WHEN NEW.tenant_id = ''
    BEGIN SELECT RAISE(ABORT, 'group_limits.tenant_id is required'); END;
  CREATE TRIGGER group_limits_tenant_immutable BEFORE UPDATE OF tenant_id ON group_limits WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'group_limits.tenant_id can not change'); END;
  `,
  // 31 - schedule keys and held jobs
  //
  // schedules.concurrency_key: the concurrency key a schedule gives the jobs it enqueues (NULL, as
  // for every existing schedule: none). idx_jobs_concurrency_waiting holds only waiting jobs that have a
  // key, so a group's waiting jobs (what a full group holds back) are counted without reading any
  // other waiting job; jobs without a key add nothing to it.
  `
  ALTER TABLE schedules ADD COLUMN concurrency_key TEXT;
  CREATE INDEX idx_jobs_concurrency_waiting ON jobs (tenant_id, queue, concurrency_key)
    WHERE state = 'waiting' AND concurrency_key IS NOT NULL;
  `,
  // 32 - job tags (docs/tags.md)
  // A job's tags: a JSON array of distinct strings (each checked against TAG_PATTERN, at most
  // MAX_TAGS), in the order given. '[]' is a job without tags, which every existing job becomes
  // (a constant default: the table is not rewritten). This column is what reads return. Filtering
  // by tag will go through a lookup table of its own, (tenant_id, tag, job_id), filled from this
  // column by the migration that adds it.
  `
  ALTER TABLE jobs ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  `,
  // 33 - job tag indexes (docs/tags.md)
  // One index per tag slot: a job's k-th tag is found through idx_jobs_tag_k, keyed
  // (tenant_id, tag, id) so that a filter reads one tenant's jobs with the tag newest first (the
  // order listJobs pages in). Partial: only jobs with a k-th tag have an entry, so an untagged job
  // adds nothing to any of them, and a job with n tags adds n entries. The expression must be
  // written the same way in the queries (SqliteTenantStore.listJobs) for SQLite to use the index.
  // Ten slots: MAX_TAGS. Indexes derived from jobs.tags by the database itself, so nothing on the
  // write path keeps them up to date, and they can't disagree with the column.
  `
  CREATE INDEX idx_jobs_tag_0 ON jobs (tenant_id, json_extract(tags, '$[0]'), id) WHERE json_extract(tags, '$[0]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_1 ON jobs (tenant_id, json_extract(tags, '$[1]'), id) WHERE json_extract(tags, '$[1]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_2 ON jobs (tenant_id, json_extract(tags, '$[2]'), id) WHERE json_extract(tags, '$[2]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_3 ON jobs (tenant_id, json_extract(tags, '$[3]'), id) WHERE json_extract(tags, '$[3]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_4 ON jobs (tenant_id, json_extract(tags, '$[4]'), id) WHERE json_extract(tags, '$[4]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_5 ON jobs (tenant_id, json_extract(tags, '$[5]'), id) WHERE json_extract(tags, '$[5]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_6 ON jobs (tenant_id, json_extract(tags, '$[6]'), id) WHERE json_extract(tags, '$[6]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_7 ON jobs (tenant_id, json_extract(tags, '$[7]'), id) WHERE json_extract(tags, '$[7]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_8 ON jobs (tenant_id, json_extract(tags, '$[8]'), id) WHERE json_extract(tags, '$[8]') IS NOT NULL;
  CREATE INDEX idx_jobs_tag_9 ON jobs (tenant_id, json_extract(tags, '$[9]'), id) WHERE json_extract(tags, '$[9]') IS NOT NULL;
  `,
  // 34 - schedule tags (docs/tags.md)
  // The tags every job of a schedule gets, as jobs.tags holds them: a JSON array, '[]' for none
  // (every existing schedule; a constant default, so the table is not rewritten). Not indexed:
  // schedules aren't listed by tag.
  `
  ALTER TABLE schedules ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  `,
  // 35 - webhook tag filters (docs/tags.md, "Events, webhooks and the event stream")
  // A webhook can be sent only the events of jobs with some tags: tags, a JSON array of distinct
  // tags (at most MAX_FILTER_TAGS), '[]' for no tag filter, which every existing webhook gets; and
  // tag_match, 'all' or 'any'. Constant defaults: the table is not rewritten. Matched when events
  // are fanned out, against the tags each event recorded: nothing is indexed.
  `
  ALTER TABLE webhooks ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  ALTER TABLE webhooks ADD COLUMN tag_match TEXT NOT NULL DEFAULT 'all' CHECK (tag_match IN ('all', 'any'));
  `,
  // 36 - archive tags (docs/tags.md)
  // The archive keeps a job's tags, and a restore puts them back, as it does the group and the
  // labels. '[]' for every row archived before (a constant default: the table is not rewritten).
  // Not indexed: the archive is not listed by tag.
  `
  ALTER TABLE job_archive ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  `,
  // 37 - job logs (docs/job-logs.md)
  //
  // job_logs: the lines a handler writes while its job runs. A line belongs to its job (a foreign
  // key, ON DELETE CASCADE: lines go with their job, and only then) and, like job_events, has no
  // tenant of its own: it is written and read only through its job's row, under the tenant
  // condition. seq orders a job's lines (1, 2, 3... in the order they were stored, across
  // attempts); attempt is the log attempt that wrote it. bytes is the line's size as the caps
  // count it, computed by the statement that stores it. Lines never change (a trigger).
  //
  // job_log_attempts: one row per attempt that wrote (an attempt is a lease: lease_key is a hash of
  // its token, which tells a new attempt from the current one even after a retry restarted the
  // job's attempt count). It counts the attempt's lines, bytes and dropped lines. It carries its
  // tenant (never empty, never changed), so that its bytes can be given back to the tenant when it
  // is deleted with its job, after the job's row is gone.
  //
  // job_log_usage: the bytes of each tenant's lines, for the tenant cap. Kept by triggers: a stored
  // line adds its bytes to its attempt and its tenant; a deleted attempt (with its job) gives its
  // bytes back. The store's INSERT checks every cap against these counters in the same statement.
  `
  CREATE TABLE job_logs (
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL CHECK (seq > 0),
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    at INTEGER NOT NULL,
    level TEXT NOT NULL CHECK (level IN ('debug', 'info', 'warn', 'error')),
    message TEXT NOT NULL,
    fields TEXT,
    bytes INTEGER NOT NULL CHECK (bytes > 0),
    PRIMARY KEY (job_id, seq)
  );
  CREATE INDEX idx_job_logs_attempt ON job_logs (job_id, attempt, seq);
  CREATE TABLE job_log_attempts (
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    job_attempt INTEGER NOT NULL,
    started_at INTEGER,
    lease_key TEXT NOT NULL,
    lines INTEGER NOT NULL DEFAULT 0,
    bytes INTEGER NOT NULL DEFAULT 0,
    dropped INTEGER NOT NULL DEFAULT 0,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    PRIMARY KEY (job_id, attempt)
  );
  CREATE TABLE job_log_usage (
    tenant_id TEXT NOT NULL PRIMARY KEY CHECK (tenant_id <> ''),
    bytes INTEGER NOT NULL DEFAULT 0
  );
  CREATE TRIGGER job_logs_append_only BEFORE UPDATE ON job_logs
    BEGIN SELECT RAISE(ABORT, 'job_logs is append-only'); END;
  CREATE TRIGGER job_logs_counted AFTER INSERT ON job_logs
  BEGIN
    UPDATE job_log_attempts SET lines = lines + 1, bytes = bytes + NEW.bytes WHERE job_id = NEW.job_id AND attempt = NEW.attempt;
    UPDATE job_log_usage SET bytes = bytes + NEW.bytes
     WHERE tenant_id = (SELECT tenant_id FROM job_log_attempts WHERE job_id = NEW.job_id AND attempt = NEW.attempt);
  END;
  CREATE TRIGGER job_log_attempts_released AFTER DELETE ON job_log_attempts
  BEGIN
    UPDATE job_log_usage SET bytes = bytes - OLD.bytes WHERE tenant_id = OLD.tenant_id;
  END;
  CREATE TRIGGER job_log_attempts_tenant_immutable BEFORE UPDATE OF tenant_id ON job_log_attempts WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'job_log_attempts.tenant_id can not change'); END;
  `,
  // 38 - job log level counts (docs/job-logs.md, "Reading over HTTP")
  //
  // Each attempt counts its stored lines per level, kept by the same trigger as its other
  // counters, so a job's log summary never reads its lines. Existing attempts are counted from
  // their lines once, here.
  `
  ALTER TABLE job_log_attempts ADD COLUMN debug_lines INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_attempts ADD COLUMN info_lines INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_attempts ADD COLUMN warn_lines INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_attempts ADD COLUMN error_lines INTEGER NOT NULL DEFAULT 0;
  UPDATE job_log_attempts SET
    debug_lines = (SELECT count(*) FROM job_logs l WHERE l.job_id = job_log_attempts.job_id AND l.attempt = job_log_attempts.attempt AND l.level = 'debug'),
    info_lines = (SELECT count(*) FROM job_logs l WHERE l.job_id = job_log_attempts.job_id AND l.attempt = job_log_attempts.attempt AND l.level = 'info'),
    warn_lines = (SELECT count(*) FROM job_logs l WHERE l.job_id = job_log_attempts.job_id AND l.attempt = job_log_attempts.attempt AND l.level = 'warn'),
    error_lines = (SELECT count(*) FROM job_logs l WHERE l.job_id = job_log_attempts.job_id AND l.attempt = job_log_attempts.attempt AND l.level = 'error');
  DROP TRIGGER job_logs_counted;
  CREATE TRIGGER job_logs_counted AFTER INSERT ON job_logs
  BEGIN
    UPDATE job_log_attempts SET lines = lines + 1, bytes = bytes + NEW.bytes,
           debug_lines = debug_lines + (NEW.level = 'debug'), info_lines = info_lines + (NEW.level = 'info'),
           warn_lines = warn_lines + (NEW.level = 'warn'), error_lines = error_lines + (NEW.level = 'error')
     WHERE job_id = NEW.job_id AND attempt = NEW.attempt;
    UPDATE job_log_usage SET bytes = bytes + NEW.bytes
     WHERE tenant_id = (SELECT tenant_id FROM job_log_attempts WHERE job_id = NEW.job_id AND attempt = NEW.attempt);
  END;
  `,
  // 39 - job log retention (docs/job-logs.md, "Retention")
  //
  // The lines of a finished job can be removed before the job is (pruned). The attempt rows stay,
  // with their counters as written (lines, bytes, per level, dropped) and the time they were
  // pruned (pruned_at), so a pruned log reads as pruned, not as empty, and attempt and line
  // numbers go on after a retry. Setting pruned_at gives the attempt's bytes back to its tenant
  // (a trigger); deleting a pruned attempt (with its job) gives nothing back twice.
  // pruned_through_*: how far through its finished jobs (by finish time, then id) the tenant's
  // pruning has looked, so a pass never scans what an earlier one already did.
  // idx_jobs_ended: a tenant's finished jobs (completed, dead, cancelled or expired) by finish time.
  `
  ALTER TABLE job_log_attempts ADD COLUMN pruned_at INTEGER;
  ALTER TABLE job_log_usage ADD COLUMN pruned_through_at INTEGER;
  ALTER TABLE job_log_usage ADD COLUMN pruned_through_id TEXT;
  CREATE INDEX idx_jobs_ended ON jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'dead', 'cancelled', 'expired');
  DROP TRIGGER job_log_attempts_released;
  CREATE TRIGGER job_log_attempts_released AFTER DELETE ON job_log_attempts WHEN OLD.pruned_at IS NULL
  BEGIN
    UPDATE job_log_usage SET bytes = bytes - OLD.bytes WHERE tenant_id = OLD.tenant_id;
  END;
  CREATE TRIGGER job_log_attempts_pruned AFTER UPDATE OF pruned_at ON job_log_attempts
    WHEN OLD.pruned_at IS NULL AND NEW.pruned_at IS NOT NULL
  BEGIN
    UPDATE job_log_usage SET bytes = bytes - OLD.bytes WHERE tenant_id = OLD.tenant_id;
  END;
  `,
  // 40 - per-tenant job log caps, and job log metrics (docs/job-logs.md, "Per-tenant caps",
  // "Metrics")
  //
  // tenants.job_log_max_*: a tenant's own caps (NULL: the server's setting), read by the append's
  // INSERT itself. job_log_attempts.capped: lines the store refused for a cap (dropped also counts
  // those its writer dropped). job_log_usage: the tenant's counters for /metrics, one row to read
  // at a scrape: lines kept (with bytes, as before), and, over its whole life (they never go
  // down, not even when jobs are deleted), lines dropped, lines pruned, and jobs that hit a cap.
  // All kept by the triggers: a stored line, a pruned or deleted attempt, a dropped count.
  // Existing counts are filled in once from the attempts; jobs that hit a cap before this are not
  // known (capped was not kept), and are counted from here on.
  `
  ALTER TABLE tenants ADD COLUMN job_log_max_line_bytes INTEGER CHECK (job_log_max_line_bytes > 0);
  ALTER TABLE tenants ADD COLUMN job_log_max_attempt_bytes INTEGER CHECK (job_log_max_attempt_bytes > 0);
  ALTER TABLE tenants ADD COLUMN job_log_max_job_bytes INTEGER CHECK (job_log_max_job_bytes > 0);
  ALTER TABLE tenants ADD COLUMN job_log_max_tenant_bytes INTEGER CHECK (job_log_max_tenant_bytes > 0);
  ALTER TABLE job_log_attempts ADD COLUMN capped INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_usage ADD COLUMN lines INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_usage ADD COLUMN dropped_total INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_usage ADD COLUMN pruned_total INTEGER NOT NULL DEFAULT 0;
  ALTER TABLE job_log_usage ADD COLUMN capped_jobs INTEGER NOT NULL DEFAULT 0;
  UPDATE job_log_usage SET
    lines = (SELECT COALESCE(sum(a.lines), 0) FROM job_log_attempts a WHERE a.tenant_id = job_log_usage.tenant_id AND a.pruned_at IS NULL),
    dropped_total = (SELECT COALESCE(sum(a.dropped), 0) FROM job_log_attempts a WHERE a.tenant_id = job_log_usage.tenant_id),
    pruned_total = (SELECT COALESCE(sum(a.lines), 0) FROM job_log_attempts a WHERE a.tenant_id = job_log_usage.tenant_id AND a.pruned_at IS NOT NULL);
  DROP TRIGGER job_logs_counted;
  CREATE TRIGGER job_logs_counted AFTER INSERT ON job_logs
  BEGIN
    UPDATE job_log_attempts SET lines = lines + 1, bytes = bytes + NEW.bytes,
           debug_lines = debug_lines + (NEW.level = 'debug'), info_lines = info_lines + (NEW.level = 'info'),
           warn_lines = warn_lines + (NEW.level = 'warn'), error_lines = error_lines + (NEW.level = 'error')
     WHERE job_id = NEW.job_id AND attempt = NEW.attempt;
    UPDATE job_log_usage SET bytes = bytes + NEW.bytes, lines = lines + 1
     WHERE tenant_id = (SELECT tenant_id FROM job_log_attempts WHERE job_id = NEW.job_id AND attempt = NEW.attempt);
  END;
  DROP TRIGGER job_log_attempts_released;
  CREATE TRIGGER job_log_attempts_released AFTER DELETE ON job_log_attempts WHEN OLD.pruned_at IS NULL
  BEGIN
    UPDATE job_log_usage SET bytes = bytes - OLD.bytes, lines = lines - OLD.lines WHERE tenant_id = OLD.tenant_id;
  END;
  DROP TRIGGER job_log_attempts_pruned;
  CREATE TRIGGER job_log_attempts_pruned AFTER UPDATE OF pruned_at ON job_log_attempts
    WHEN OLD.pruned_at IS NULL AND NEW.pruned_at IS NOT NULL
  BEGIN
    UPDATE job_log_usage SET bytes = bytes - OLD.bytes, lines = lines - OLD.lines, pruned_total = pruned_total + OLD.lines WHERE tenant_id = OLD.tenant_id;
  END;
  CREATE TRIGGER job_log_attempts_dropped AFTER UPDATE OF dropped, capped ON job_log_attempts
    WHEN NEW.dropped <> OLD.dropped OR NEW.capped <> OLD.capped
  BEGIN
    UPDATE job_log_usage SET dropped_total = dropped_total + (NEW.dropped - OLD.dropped),
           capped_jobs = capped_jobs + (OLD.capped = 0 AND NEW.capped > 0
             AND NOT EXISTS (SELECT 1 FROM job_log_attempts o WHERE o.job_id = NEW.job_id AND o.attempt <> NEW.attempt AND o.capped > 0))
     WHERE tenant_id = NEW.tenant_id;
  END;
  `,
  // 41 - circuit breakers (docs/circuit-breaker.md). A queue's breaker settings are columns of
  // queues, all NULL for a queue without one (so every existing queue has none). Its state, which
  // changes with every counted outcome, is a row of its own in queue_breakers, from the moment it
  // is turned on until it is turned off; a breaker with no row is closed.
  `
  ALTER TABLE queues ADD COLUMN breaker_failure_rate REAL;
  ALTER TABLE queues ADD COLUMN breaker_min_calls INTEGER;
  ALTER TABLE queues ADD COLUMN breaker_window_ms INTEGER;
  ALTER TABLE queues ADD COLUMN breaker_cooldown_ms INTEGER;
  ALTER TABLE queues ADD COLUMN breaker_max_cooldown_ms INTEGER;
  ALTER TABLE queues ADD COLUMN breaker_probes INTEGER;
  CREATE TABLE queue_breakers (
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    queue TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('closed', 'open', 'forced_open')),
    since INTEGER NOT NULL,
    open_until INTEGER,
    cooldown_ms INTEGER,
    window_start INTEGER NOT NULL,
    calls INTEGER NOT NULL,
    failures INTEGER NOT NULL,
    prev_calls INTEGER NOT NULL,
    prev_failures INTEGER NOT NULL,
    probe_successes INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, queue)
  );
  CREATE TRIGGER queue_breakers_tenant_immutable BEFORE UPDATE OF tenant_id ON queue_breakers WHEN NEW.tenant_id IS NOT OLD.tenant_id
    BEGIN SELECT RAISE(ABORT, 'queue_breakers.tenant_id can not change'); END;
  `,
  // 42 - queue hours: when a queue hands out jobs (weekly ranges in a time zone, and blackouts),
  // as JSON text written by queueHoursText (src/core/hours.ts); NULL, as for every existing queue,
  // is none: always open. Adding a nullable column doesn't rewrite the table.
  `
  ALTER TABLE queues ADD COLUMN hours TEXT;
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
  "token expiry and rotation, webhook secret rotation",
  "tenants",
  "event log",
  "rate limit buckets",
  "job groups",
  "per-group limits",
  "priority aging",
  "audited queue changes",
  "per-queue retention",
  "job archive",
  "audit details",
  "batches",
  "worker registry and job labels",
  "stale worker indexes",
  "worker drain and unroutable jobs",
  "worker details",
  "worker quotas",
  "worker retention indexes",
  "worker list index",
  "job deadlines",
  "concurrency groups",
  "schedule keys and held jobs",
  "job tags",
  "job tag indexes",
  "schedule tags",
  "webhook tag filters",
  "archive tags",
  "job logs",
  "job log level counts",
  "job log retention",
  "per-tenant job log caps and job log metrics",
  "circuit breakers",
  "queue hours",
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
