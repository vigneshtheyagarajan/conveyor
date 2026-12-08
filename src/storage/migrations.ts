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
  // 13 - job tags (docs/tags.md)
  // A job's tags: a JSON array of distinct strings (each checked against TAG_PATTERN, at most
  // MAX_TAGS), in the order given. '[]' is a job without tags, which every existing job becomes
  // (a constant default: the table is not rewritten). This column is what reads return. Filtering
  // by tag will go through a lookup table of its own, (tenant_id, tag, job_id), filled from this
  // column by the migration that adds it.
  `
  ALTER TABLE jobs ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  `,
  // 14 - job tag indexes (docs/tags.md)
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
  // 15 - schedule tags (docs/tags.md)
  // The tags every job of a schedule gets, as jobs.tags holds them: a JSON array, '[]' for none
  // (every existing schedule; a constant default, so the table is not rewritten). Not indexed:
  // schedules aren't listed by tag.
  `
  ALTER TABLE schedules ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  `,
  // 16 - audit details (docs/tags.md, "Bulk actions")
  // What a bulk action was asked to do and did: its filter and counts, as JSON; NULL for every
  // other entry (all of those from before). Ids and counts, like the rest of the log: never
  // secrets or payloads. Adding a column fires no trigger: the log stays append-only.
  `
  ALTER TABLE audit_log ADD COLUMN details TEXT;
  `,
  // 17 - webhook tag filters (docs/tags.md, "Events, webhooks and the event stream")
  // A webhook can be sent only the events of jobs with some tags: tags, a JSON array of distinct
  // tags (at most MAX_FILTER_TAGS), '[]' for no tag filter, which every existing webhook gets; and
  // tag_match, 'all' or 'any'. Constant defaults: the table is not rewritten. Matched when events
  // are fanned out, against the tags each event recorded: nothing is indexed.
  `
  ALTER TABLE webhooks ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
  ALTER TABLE webhooks ADD COLUMN tag_match TEXT NOT NULL DEFAULT 'all' CHECK (tag_match IN ('all', 'any'));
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
  "job tags",
  "job tag indexes",
  "schedule tags",
  "audit details",
  "webhook tag filters",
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
