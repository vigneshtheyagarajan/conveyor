// PostgreSQL's migrations, applied by the shared runner (../migrate.ts). PostgreSQL starts at a
// baseline: one migration that creates the schema SQLite reaches through its versions 1-9 (the
// same tables, columns, nullability, keys and unique constraints; schema-parity.test.ts checks
// this). From version 10 on, each migration is added here and to SQLite's list in the same change.
//
// Every name is qualified with {{schema}}, replaced with the quoted schema name when the
// migration runs (so nothing depends on search_path, and an application's own "jobs" table can't
// clash). The checksum is of this text, so it is the same whatever the schema is called.
//
// Types: times are bigint milliseconds since the epoch (exact, like the numbers Conveyor passes;
// timestamptz would round-trip through floating point). Counts and limits are bigint too (any safe
// integer). JSON is text, stored exactly as written, as in SQLite. Text that is compared or
// sorted uses the "C" collation: byte order, like SQLite, whatever the database's default is.
// This must run on PostgreSQL 14 and later.
import { defineMigrations } from "../migrate.js";

export const SCHEMA_TOKEN = "{{schema}}";

export const PG_MIGRATIONS = defineMigrations([
  {
    version: 9,
    name: "baseline",
    baseline: true,
    sql: `
CREATE TABLE {{schema}}.jobs (
  id text COLLATE "C" PRIMARY KEY,
  queue text COLLATE "C" NOT NULL,
  name text COLLATE "C" NOT NULL,
  payload text NOT NULL DEFAULT 'null',
  state text COLLATE "C" NOT NULL,
  priority integer NOT NULL DEFAULT 0,
  attempts bigint NOT NULL DEFAULT 0,
  max_attempts bigint NOT NULL DEFAULT 3,
  backoff text,
  timeout_ms bigint NOT NULL DEFAULT 0,
  run_at bigint NOT NULL,
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL,
  started_at bigint,
  finished_at bigint,
  worker_id text COLLATE "C",
  lease_token text COLLATE "C",
  lease_expires_at bigint,
  progress double precision NOT NULL DEFAULT 0,
  result text,
  last_error text,
  unique_key text COLLATE "C",
  schedule_id text COLLATE "C",
  flow_id text COLLATE "C",
  flow_key text COLLATE "C",
  terminated_by text COLLATE "C"
);
-- Claims: the best waiting job of a queue.
CREATE INDEX idx_jobs_claim ON {{schema}}.jobs (queue, priority DESC, run_at, id) WHERE state = 'waiting';
-- The reaper, the promoter, retention and the reconcile sweep.
CREATE INDEX idx_jobs_lease ON {{schema}}.jobs (lease_expires_at) WHERE state = 'active';
CREATE INDEX idx_jobs_delayed ON {{schema}}.jobs (run_at) WHERE state = 'delayed';
CREATE INDEX idx_jobs_finished ON {{schema}}.jobs (finished_at) WHERE state IN ('completed', 'cancelled');
CREATE INDEX idx_jobs_blocked ON {{schema}}.jobs (id) WHERE state = 'blocked';
-- Listing and counting.
CREATE INDEX idx_jobs_queue_state ON {{schema}}.jobs (queue, state, id);
CREATE INDEX idx_jobs_state ON {{schema}}.jobs (state, id);
-- One unfinished job per queue and unique key (SQLite migrations 8 and 9).
CREATE UNIQUE INDEX idx_jobs_unique_unfinished ON {{schema}}.jobs (queue, unique_key)
  WHERE unique_key IS NOT NULL AND state IN ('blocked', 'delayed', 'waiting', 'active');
CREATE INDEX idx_jobs_schedule ON {{schema}}.jobs (schedule_id, state);
CREATE UNIQUE INDEX idx_jobs_flow ON {{schema}}.jobs (flow_id, flow_key) WHERE flow_id IS NOT NULL;
CREATE INDEX idx_jobs_terminated_by ON {{schema}}.jobs (terminated_by) WHERE terminated_by IS NOT NULL;

CREATE TABLE {{schema}}.queues (
  name text COLLATE "C" PRIMARY KEY,
  paused boolean NOT NULL DEFAULT false,
  concurrency bigint NOT NULL DEFAULT 0,
  rate_limit_max bigint NOT NULL DEFAULT 0,
  rate_limit_interval_ms bigint NOT NULL DEFAULT 0,
  default_max_attempts bigint NOT NULL DEFAULT 3,
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL
);

CREATE TABLE {{schema}}.job_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id text COLLATE "C" NOT NULL REFERENCES {{schema}}.jobs (id) ON DELETE CASCADE,
  type text NOT NULL,
  data text,
  at bigint NOT NULL
);
CREATE INDEX idx_job_events_job ON {{schema}}.job_events (job_id, id);

CREATE TABLE {{schema}}.schedules (
  id text COLLATE "C" PRIMARY KEY,
  name text COLLATE "C" NOT NULL UNIQUE,
  queue text COLLATE "C" NOT NULL,
  job_name text COLLATE "C" NOT NULL,
  payload text NOT NULL DEFAULT 'null',
  cron text NOT NULL,
  timezone text NOT NULL DEFAULT 'UTC',
  enabled boolean NOT NULL DEFAULT true,
  overlap text NOT NULL DEFAULT 'allow',
  next_run_at bigint NOT NULL,
  last_run_at bigint,
  last_job_id text COLLATE "C",
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL
);
CREATE INDEX idx_schedules_due ON {{schema}}.schedules (next_run_at) WHERE enabled;

CREATE TABLE {{schema}}.webhooks (
  id text COLLATE "C" PRIMARY KEY,
  url text NOT NULL,
  secret text NOT NULL,
  events text NOT NULL,
  queues text NOT NULL DEFAULT '[]',
  enabled boolean NOT NULL DEFAULT true,
  created_at bigint NOT NULL
);

CREATE TABLE {{schema}}.webhook_deliveries (
  id text COLLATE "C" PRIMARY KEY,
  webhook_id text COLLATE "C" NOT NULL REFERENCES {{schema}}.webhooks (id) ON DELETE CASCADE,
  event text NOT NULL,
  body text NOT NULL,
  status text COLLATE "C" NOT NULL,
  attempts bigint NOT NULL DEFAULT 0,
  last_status_code integer,
  last_error text,
  next_attempt_at bigint,
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL
);
CREATE INDEX idx_deliveries_webhook ON {{schema}}.webhook_deliveries (webhook_id, created_at);
CREATE INDEX idx_deliveries_pending ON {{schema}}.webhook_deliveries (status, next_attempt_at);

CREATE TABLE {{schema}}.api_tokens (
  id text COLLATE "C" PRIMARY KEY,
  name text NOT NULL,
  hash text COLLATE "C" NOT NULL UNIQUE,
  scopes text NOT NULL,
  created_at bigint NOT NULL,
  last_used_at bigint,
  revoked_at bigint
);

-- parent_id has no foreign key: an edge outlives its parent (see SQLite migration 9).
CREATE TABLE {{schema}}.job_dependencies (
  child_id text COLLATE "C" NOT NULL REFERENCES {{schema}}.jobs (id) ON DELETE CASCADE,
  parent_id text COLLATE "C" NOT NULL,
  on_failure text NOT NULL DEFAULT 'fail' CHECK (on_failure IN ('fail', 'ignore', 'continue')),
  PRIMARY KEY (child_id, parent_id),
  CHECK (child_id <> parent_id)
);
CREATE INDEX idx_job_deps_parent ON {{schema}}.job_dependencies (parent_id, child_id);

CREATE TABLE {{schema}}.flow_events (
  flow_id text COLLATE "C" PRIMARY KEY,
  event text NOT NULL CHECK (event IN ('flow.completed', 'flow.failed')),
  reason text CHECK (reason IN ('dead', 'cancelled')),
  job_id text COLLATE "C",
  at bigint NOT NULL,
  dispatched_at bigint
);
CREATE INDEX idx_flow_events_pending ON {{schema}}.flow_events (at) WHERE dispatched_at IS NULL;
`,
  },
  {
    // SQLite migration 10: token expiry and rotation, webhook secret rotation (see there).
    version: 10,
    name: "token expiry and rotation, webhook secret rotation",
    sql: `
ALTER TABLE {{schema}}.api_tokens ADD COLUMN expires_at bigint;
ALTER TABLE {{schema}}.api_tokens ADD COLUMN replaced_by text COLLATE "C";
ALTER TABLE {{schema}}.webhooks ADD COLUMN previous_secret text;
ALTER TABLE {{schema}}.webhooks ADD COLUMN previous_secret_expires_at bigint;
`,
  },
  {
    // SQLite migration 11: tenants (see there). Here the column is added NOT NULL with the
    // default 'default', which fills every existing row without rewriting the table (PostgreSQL
    // 11+ stores a constant default in the catalog), and then the default is dropped, so a write
    // that doesn't set tenant_id fails (not-null violation) instead of landing in 'default'. A
    // check refuses an empty tenant_id, and a trigger any change of a row's tenant, as SQLite's
    // triggers do. (Checking the constraint reads every existing row once.) The indexes that find jobs
    // within a tenant are rebuilt with tenant_id first; building them holds a lock that blocks
    // writes to jobs for as long as that takes.
    version: 11,
    name: "tenants",
    sql: `
CREATE TABLE {{schema}}.tenants (
  id text COLLATE "C" PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
  name text NOT NULL,
  status text COLLATE "C" NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended')),
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL,
  max_unfinished_jobs bigint CHECK (max_unfinished_jobs >= 0),
  max_schedules bigint CHECK (max_schedules >= 0),
  max_webhooks bigint CHECK (max_webhooks >= 0),
  max_tokens bigint CHECK (max_tokens >= 0),
  max_enqueue_per_minute bigint CHECK (max_enqueue_per_minute >= 0)
);
INSERT INTO {{schema}}.tenants (id, name, status, created_at, updated_at)
  VALUES ('default', 'Default', 'active', (extract(epoch FROM clock_timestamp()) * 1000)::bigint, (extract(epoch FROM clock_timestamp()) * 1000)::bigint);

-- The audit log (see SQLite migration 11): append-only.
CREATE TABLE {{schema}}.audit_log (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT audit_log_tenant_id_not_empty CHECK (tenant_id <> ''),
  actor_kind text COLLATE "C" NOT NULL CHECK (actor_kind IN ('tenant', 'system', 'cli', 'library')),
  token_id text COLLATE "C",
  action text COLLATE "C" NOT NULL,
  target_id text COLLATE "C" NOT NULL,
  at bigint NOT NULL,
  request_id text
);
CREATE INDEX idx_audit_tenant ON {{schema}}.audit_log (tenant_id, id);
CREATE INDEX idx_audit_at ON {{schema}}.audit_log (at, id);
CREATE FUNCTION {{schema}}.audit_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'audit_log is append-only' USING ERRCODE = 'check_violation';
END
$$;
CREATE TRIGGER audit_log_append_only BEFORE UPDATE ON {{schema}}.audit_log
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.audit_log_append_only();
-- Deletes only by retention (see SQLite migration 11): the cutoff only moves forward.
CREATE TABLE {{schema}}.audit_retention (
  id bigint PRIMARY KEY CHECK (id = 1),
  cutoff bigint NOT NULL
);
INSERT INTO {{schema}}.audit_retention (id, cutoff) VALUES (1, 0);
CREATE FUNCTION {{schema}}.audit_log_delete_retained() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.at >= (SELECT cutoff FROM {{schema}}.audit_retention WHERE id = 1) THEN
    RAISE EXCEPTION 'audit_log entries are deleted only by retention, once older than its cutoff' USING ERRCODE = 'check_violation';
  END IF;
  RETURN OLD;
END
$$;
CREATE TRIGGER audit_log_delete_retained BEFORE DELETE ON {{schema}}.audit_log
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.audit_log_delete_retained();
CREATE FUNCTION {{schema}}.audit_retention_forward() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    RAISE EXCEPTION 'the audit retention cutoff can not be deleted' USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.cutoff < OLD.cutoff OR NEW.id IS DISTINCT FROM OLD.id THEN
    RAISE EXCEPTION 'the audit retention cutoff only moves forward' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER audit_retention_forward BEFORE UPDATE ON {{schema}}.audit_retention
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.audit_retention_forward();
CREATE TRIGGER audit_retention_kept BEFORE DELETE ON {{schema}}.audit_retention
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.audit_retention_forward();

-- System-admin tokens (see SQLite migration 11).
CREATE TABLE {{schema}}.system_tokens (
  id text COLLATE "C" PRIMARY KEY,
  name text NOT NULL,
  hash text COLLATE "C" NOT NULL UNIQUE,
  created_at bigint NOT NULL,
  last_used_at bigint,
  revoked_at bigint,
  expires_at bigint
);

ALTER TABLE {{schema}}.jobs ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT jobs_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.jobs ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE {{schema}}.job_dependencies ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT job_dependencies_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.job_dependencies ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE {{schema}}.queues ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT queues_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.queues ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE {{schema}}.schedules ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT schedules_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.schedules ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE {{schema}}.webhooks ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT webhooks_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.webhooks ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE {{schema}}.flow_events ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT flow_events_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.flow_events ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE {{schema}}.api_tokens ADD COLUMN tenant_id text COLLATE "C" NOT NULL DEFAULT 'default' CONSTRAINT api_tokens_tenant_id_not_empty CHECK (tenant_id <> '');
ALTER TABLE {{schema}}.api_tokens ALTER COLUMN tenant_id DROP DEFAULT;

CREATE FUNCTION {{schema}}.tenant_id_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.tenant_id IS DISTINCT FROM OLD.tenant_id THEN
    RAISE EXCEPTION '%.tenant_id can not change', TG_TABLE_NAME USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER jobs_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.jobs
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE TRIGGER job_dependencies_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.job_dependencies
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE TRIGGER queues_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.queues
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE TRIGGER schedules_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.schedules
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE TRIGGER webhooks_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.webhooks
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE TRIGGER flow_events_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.flow_events
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE TRIGGER api_tokens_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.api_tokens
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
-- A dependency edge joins two jobs of its own tenant (the store checks it too; this is the
-- database's own guard). A parent that doesn't exist passes: edges outlive their parents.
CREATE FUNCTION {{schema}}.job_dependencies_same_tenant() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  -- A missing or empty tenant is left to NOT NULL and the check constraint, which say so.
  IF NEW.tenant_id <> '' AND EXISTS (SELECT 1 FROM {{schema}}.jobs WHERE id IN (NEW.child_id, NEW.parent_id) AND tenant_id <> NEW.tenant_id) THEN
    RAISE EXCEPTION 'job_dependencies: a dependency edge can not cross tenants' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER job_dependencies_same_tenant BEFORE INSERT ON {{schema}}.job_dependencies
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.job_dependencies_same_tenant();
CREATE TRIGGER job_dependencies_same_tenant_update BEFORE UPDATE OF child_id, parent_id ON {{schema}}.job_dependencies
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.job_dependencies_same_tenant();

ALTER TABLE {{schema}}.queues DROP CONSTRAINT queues_pkey, ADD CONSTRAINT queues_pkey PRIMARY KEY (tenant_id, name);
ALTER TABLE {{schema}}.schedules DROP CONSTRAINT schedules_name_key, ADD CONSTRAINT schedules_tenant_id_name_key UNIQUE (tenant_id, name);

DROP INDEX {{schema}}.idx_jobs_claim;
CREATE INDEX idx_jobs_claim ON {{schema}}.jobs (tenant_id, queue, priority DESC, run_at, id) WHERE state = 'waiting';
DROP INDEX {{schema}}.idx_jobs_queue_state;
CREATE INDEX idx_jobs_queue_state ON {{schema}}.jobs (tenant_id, queue, state, id);
DROP INDEX {{schema}}.idx_jobs_state;
CREATE INDEX idx_jobs_state ON {{schema}}.jobs (tenant_id, state, id);
CREATE INDEX idx_jobs_tenant ON {{schema}}.jobs (tenant_id, id);
-- Promotion and retention take a fair share per tenant (one tenant's backlog can't hold back
-- another's): their indexes find one tenant's due or finished jobs.
DROP INDEX {{schema}}.idx_jobs_delayed;
CREATE INDEX idx_jobs_delayed ON {{schema}}.jobs (tenant_id, run_at, id) WHERE state = 'delayed';
DROP INDEX {{schema}}.idx_jobs_finished;
CREATE INDEX idx_jobs_finished ON {{schema}}.jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled');
-- Quotas and usage count within a tenant through these (never a scan of the table).
CREATE INDEX idx_jobs_unfinished ON {{schema}}.jobs (tenant_id) WHERE state IN ('blocked', 'delayed', 'waiting', 'active');
CREATE INDEX idx_jobs_created ON {{schema}}.jobs (tenant_id, created_at);
CREATE INDEX idx_webhooks_tenant ON {{schema}}.webhooks (tenant_id);
CREATE INDEX idx_api_tokens_tenant ON {{schema}}.api_tokens (tenant_id);
DROP INDEX {{schema}}.idx_jobs_unique_unfinished;
CREATE UNIQUE INDEX idx_jobs_unique_unfinished ON {{schema}}.jobs (tenant_id, queue, unique_key)
  WHERE unique_key IS NOT NULL AND state IN ('blocked', 'delayed', 'waiting', 'active');
`,
  },
  {
    // The event log (SQLite migration 12). Here position is assigned after commit by
    // PostgresStore.sequenceEvents: identity values are drawn at insert, and transactions commit
    // in any order, so ids are not the order in which events become visible. Rows waiting for a
    // position are found through idx_events_unsequenced.
    version: 12,
    name: "event log",
    sql: `
CREATE TABLE {{schema}}.events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  position bigint UNIQUE,
  uid text COLLATE "C" NOT NULL,
  type text COLLATE "C" NOT NULL,
  job_id text COLLATE "C",
  queue text COLLATE "C",
  flow_id text COLLATE "C",
  order_key text COLLATE "C" NOT NULL,
  data text NOT NULL,
  traceparent text,
  at bigint NOT NULL,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT events_tenant_id_not_empty CHECK (tenant_id <> '')
);
CREATE TRIGGER events_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.events
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE INDEX idx_events_unsequenced ON {{schema}}.events (id) WHERE position IS NULL;
CREATE TABLE {{schema}}.event_sequence (
  id bigint PRIMARY KEY CHECK (id = 1),
  last_position bigint NOT NULL
);
CREATE TABLE {{schema}}.event_consumers (
  name text COLLATE "C" NOT NULL,
  position bigint NOT NULL DEFAULT 0,
  updated_at bigint NOT NULL,
  tenant_id text COLLATE "C" NOT NULL,
  PRIMARY KEY (tenant_id, name)
);
ALTER TABLE {{schema}}.jobs ADD COLUMN traceparent text;
ALTER TABLE {{schema}}.webhook_deliveries
  ADD COLUMN event_uid text COLLATE "C",
  ADD COLUMN order_key text COLLATE "C",
  ADD COLUMN seq bigint,
  ADD COLUMN lease_token text COLLATE "C",
  ADD COLUMN lease_expires_at bigint,
  ADD COLUMN traceparent text;
CREATE TABLE {{schema}}.metric_samples (
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT metric_samples_tenant_id_not_empty CHECK (tenant_id <> ''),
  name text COLLATE "C" NOT NULL,
  queue text COLLATE "C" NOT NULL,
  labels text COLLATE "C" NOT NULL,
  le text COLLATE "C" NOT NULL,
  value double precision NOT NULL,
  PRIMARY KEY (tenant_id, name, queue, labels, le)
);
CREATE INDEX idx_deliveries_order ON {{schema}}.webhook_deliveries (webhook_id, order_key, seq) WHERE status = 'pending';
-- Flow verdicts not delivered yet: into the log (SQLite migration 12); the sequencer numbers them.
INSERT INTO {{schema}}.events (uid, type, job_id, flow_id, order_key, data, at, tenant_id)
  SELECT gen_random_uuid()::text, event, job_id, flow_id, 'flow:' || flow_id,
         json_build_object('tenantId', tenant_id, 'flowId', flow_id, 'event', event, 'reason', reason, 'jobId', job_id, 'at', at)::text, at, tenant_id
    FROM {{schema}}.flow_events WHERE dispatched_at IS NULL ORDER BY at, flow_id;
UPDATE {{schema}}.flow_events SET dispatched_at = at WHERE dispatched_at IS NULL;
DROP INDEX {{schema}}.idx_flow_events_pending;
`,
  },
  {
    // Cluster-wide rate limits (SQLite migration 13, docs/fairness.md): a rate-limited queue's
    // token bucket, read and written by claimNext under the queue's exclusive advisory lock.
    version: 13,
    name: "rate limit buckets",
    sql: `
CREATE TABLE {{schema}}.rate_limit_buckets (
  queue text COLLATE "C" NOT NULL,
  tokens double precision NOT NULL,
  refilled_at bigint NOT NULL,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT rate_limit_buckets_tenant_id_not_empty CHECK (tenant_id <> ''),
  PRIMARY KEY (tenant_id, queue)
);
`,
  },
  {
    // Job groups and fair claiming (SQLite migration 14, docs/fairness.md). The claim index
    // (waiting jobs only, as before) gets group_key after the queue.
    version: 14,
    name: "job groups",
    sql: `
ALTER TABLE {{schema}}.jobs ADD COLUMN group_key text COLLATE "C" NOT NULL DEFAULT '';
DROP INDEX {{schema}}.idx_jobs_claim;
CREATE INDEX idx_jobs_claim ON {{schema}}.jobs (tenant_id, queue, group_key, priority DESC, run_at, id) WHERE state = 'waiting';
CREATE TABLE {{schema}}.job_groups (
  queue text COLLATE "C" NOT NULL,
  group_key text COLLATE "C" NOT NULL,
  turn bigint NOT NULL,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT job_groups_tenant_id_not_empty CHECK (tenant_id <> ''),
  PRIMARY KEY (tenant_id, queue, group_key)
);
CREATE INDEX idx_job_groups_turn ON {{schema}}.job_groups (tenant_id, queue, turn);
`,
  },
  {
    // Per-group limits (SQLite migration 15, docs/fairness.md). The claim index holds waiting jobs
    // only here, so a group's running jobs are counted through an index of their own: grouped
    // running jobs only, so that no other job pays for it.
    version: 15,
    name: "per-group limits",
    sql: `
ALTER TABLE {{schema}}.queues
  ADD COLUMN group_concurrency bigint NOT NULL DEFAULT 0,
  ADD COLUMN group_rate_limit_max bigint NOT NULL DEFAULT 0,
  ADD COLUMN group_rate_limit_interval_ms bigint NOT NULL DEFAULT 0;
ALTER TABLE {{schema}}.job_groups
  ADD COLUMN served_at bigint,
  ADD COLUMN tokens double precision,
  ADD COLUMN refilled_at bigint;
CREATE INDEX idx_jobs_group_active ON {{schema}}.jobs (tenant_id, queue, group_key) WHERE state = 'active' AND group_key <> '';
`,
  },
  {
    // Priority aging (SQLite migration 16, docs/fairness.md). The setting only: no index.
    version: 16,
    name: "priority aging",
    sql: `
ALTER TABLE {{schema}}.queues ADD COLUMN aging_ms bigint NOT NULL DEFAULT 0;
`,
  },
  {
    // What a queue.update changed, in its audit entry (SQLite migration 17).
    version: 17,
    name: "audited queue changes",
    sql: `
ALTER TABLE {{schema}}.audit_log ADD COLUMN changes text;
`,
  },
  {
    // Per-queue retention (SQLite migration 18; docs/retention.md). Plain CREATE INDEX: the
    // runner applies a migration in a transaction, where CONCURRENTLY is not allowed.
    version: 18,
    name: "per-queue retention",
    sql: `
ALTER TABLE {{schema}}.queues
  ADD COLUMN completed_max_age_ms bigint,
  ADD COLUMN cancelled_max_age_ms bigint,
  ADD COLUMN dead_max_age_ms bigint,
  ADD COLUMN completed_max_count bigint,
  ADD COLUMN cancelled_max_count bigint,
  ADD COLUMN dead_max_count bigint;
CREATE INDEX idx_jobs_retention ON {{schema}}.jobs (tenant_id, queue, state, finished_at, id) WHERE state IN ('completed', 'cancelled', 'dead');
`,
  },
  {
    // The job archive (SQLite migration 19; docs/retention.md). archive is 0/1 here as in SQLite.
    // priority is bigint (every INTEGER of a new table is); the values come from jobs.priority.
    version: 19,
    name: "job archive",
    sql: `
ALTER TABLE {{schema}}.queues ADD COLUMN archive bigint NOT NULL DEFAULT 0 CONSTRAINT queues_archive_flag CHECK (archive IN (0, 1));
CREATE TABLE {{schema}}.job_archive (
  id text COLLATE "C" PRIMARY KEY,
  queue text COLLATE "C" NOT NULL,
  name text COLLATE "C" NOT NULL,
  payload text NOT NULL,
  state text COLLATE "C" NOT NULL CONSTRAINT job_archive_state CHECK (state IN ('completed', 'cancelled', 'dead')),
  priority bigint NOT NULL,
  attempts bigint NOT NULL,
  max_attempts bigint NOT NULL,
  backoff text,
  timeout_ms bigint NOT NULL,
  run_at bigint NOT NULL,
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL,
  started_at bigint,
  finished_at bigint,
  worker_id text COLLATE "C",
  lease_token text COLLATE "C",
  lease_expires_at bigint,
  progress double precision NOT NULL,
  result text,
  last_error text,
  unique_key text COLLATE "C",
  schedule_id text COLLATE "C",
  flow_id text COLLATE "C",
  flow_key text COLLATE "C",
  terminated_by text COLLATE "C",
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT job_archive_tenant_id_not_empty CHECK (tenant_id <> ''),
  traceparent text,
  group_key text COLLATE "C" NOT NULL DEFAULT '',
  dependencies text NOT NULL DEFAULT '[]',
  archived_at bigint NOT NULL,
  archive_reason text COLLATE "C" NOT NULL CONSTRAINT job_archive_reason CHECK (archive_reason IN ('age', 'count'))
);
CREATE TRIGGER job_archive_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.job_archive
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
CREATE INDEX idx_job_archive_queue ON {{schema}}.job_archive (tenant_id, queue, archived_at, id);
`,
  },
  {
    // What an audited action did (SQLite migration 20): JSON, NULL for the others.
    version: 20,
    name: "audit details",
    sql: `
ALTER TABLE {{schema}}.audit_log ADD COLUMN details text;
`,
  },
  {
    // Batches (SQLite migration 21). The foreign key from jobs is added NOT VALID: every existing
    // job has no batch, so there is nothing to check, and validating would scan the whole jobs
    // table while this migration holds its lock. It is enforced for every row written from now on.
    version: 21,
    name: "batches",
    sql: `
CREATE TABLE {{schema}}.batches (
  id text COLLATE "C" PRIMARY KEY,
  name text COLLATE "C" NOT NULL,
  metadata text NOT NULL DEFAULT 'null',
  state text COLLATE "C" NOT NULL CHECK (state IN ('open', 'running', 'completed', 'failed', 'cancelled')),
  jobs_blocked bigint NOT NULL DEFAULT 0 CHECK (jobs_blocked >= 0),
  jobs_delayed bigint NOT NULL DEFAULT 0 CHECK (jobs_delayed >= 0),
  jobs_waiting bigint NOT NULL DEFAULT 0 CHECK (jobs_waiting >= 0),
  jobs_active bigint NOT NULL DEFAULT 0 CHECK (jobs_active >= 0),
  jobs_completed bigint NOT NULL DEFAULT 0 CHECK (jobs_completed >= 0),
  jobs_dead bigint NOT NULL DEFAULT 0 CHECK (jobs_dead >= 0),
  jobs_cancelled bigint NOT NULL DEFAULT 0 CHECK (jobs_cancelled >= 0),
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL,
  closed_at bigint,
  finished_at bigint,
  cancelled_at bigint,
  callback text,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT batches_tenant_id_not_empty CHECK (tenant_id <> '')
);
CREATE INDEX idx_batches_tenant ON {{schema}}.batches (tenant_id, id);
CREATE TRIGGER batches_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.batches
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
ALTER TABLE {{schema}}.jobs ADD COLUMN batch_id text COLLATE "C";
ALTER TABLE {{schema}}.jobs ADD CONSTRAINT jobs_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES {{schema}}.batches (id) NOT VALID;
CREATE INDEX idx_jobs_batch ON {{schema}}.jobs (tenant_id, batch_id, id) WHERE batch_id IS NOT NULL;
-- A job's batch is of its own tenant, and never changes (the counts depend on both).
CREATE FUNCTION {{schema}}.jobs_batch_same_tenant() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM {{schema}}.batches WHERE id = NEW.batch_id AND tenant_id = NEW.tenant_id) THEN
    RAISE EXCEPTION 'jobs: a job and its batch must be of the same tenant' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END
$$;
CREATE TRIGGER jobs_batch_same_tenant BEFORE INSERT ON {{schema}}.jobs
  FOR EACH ROW WHEN (NEW.batch_id IS NOT NULL) EXECUTE FUNCTION {{schema}}.jobs_batch_same_tenant();
CREATE FUNCTION {{schema}}.jobs_batch_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'jobs.batch_id can not change' USING ERRCODE = 'check_violation';
END
$$;
CREATE TRIGGER jobs_batch_immutable BEFORE UPDATE OF batch_id ON {{schema}}.jobs
  FOR EACH ROW WHEN (NEW.batch_id IS DISTINCT FROM OLD.batch_id) EXECUTE FUNCTION {{schema}}.jobs_batch_immutable();
-- The batch quotas (NULL: the deployment's default), and the open batches they count, by index.
ALTER TABLE {{schema}}.tenants ADD COLUMN max_open_batches bigint CHECK (max_open_batches >= 0), ADD COLUMN max_jobs_per_batch bigint CHECK (max_jobs_per_batch >= 0);
CREATE INDEX idx_batches_unfinished ON {{schema}}.batches (tenant_id) WHERE state IN ('open', 'running');
-- Retention finds a tenant's finished batches by when they finished.
CREATE INDEX idx_batches_finished ON {{schema}}.batches (tenant_id, finished_at, id) WHERE state IN ('completed', 'failed', 'cancelled');
-- An archived job keeps the batch it belonged to (archive and restore carry it).
ALTER TABLE {{schema}}.job_archive ADD COLUMN batch_id text COLLATE "C";
`,
  },
  {
    // The worker registry and the labels a job requires (SQLite migration 22; see there). Adding
    // a nullable column without a default changes only the catalog: no table rewrite. Unlike
    // SQLite, the claim index is left as it is: the pick already reads its candidate rows from the
    // table (it locks the one it takes), so looking at required_labels there reads nothing more.
    version: 22,
    name: "worker registry and job labels",
    sql: `
CREATE TABLE {{schema}}.workers (
  id text COLLATE "C" NOT NULL,
  labels text NOT NULL,
  queues text NOT NULL,
  state text COLLATE "C" NOT NULL CHECK (state IN ('active', 'draining', 'stale')),
  registered_at bigint NOT NULL,
  last_heartbeat_at bigint NOT NULL,
  state_changed_at bigint NOT NULL,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT workers_tenant_id_not_empty CHECK (tenant_id <> ''),
  PRIMARY KEY (tenant_id, id)
);
ALTER TABLE {{schema}}.jobs ADD COLUMN required_labels text;
-- An archived job keeps its labels (archive and restore carry them).
ALTER TABLE {{schema}}.job_archive ADD COLUMN required_labels text;
`,
  },
  {
    // Finding stale workers and their running jobs without scanning tables (SQLite migration 23).
    // Building idx_jobs_worker reads jobs once and blocks writes to it while it runs.
    version: 23,
    name: "stale worker indexes",
    sql: `
CREATE INDEX idx_workers_heartbeat ON {{schema}}.workers (tenant_id, last_heartbeat_at) WHERE state <> 'stale';
CREATE INDEX idx_jobs_worker ON {{schema}}.jobs (tenant_id, worker_id, id) WHERE state = 'active';
`,
  },
  {
    // Draining workers, and finding jobs no worker can run (SQLite migration 24). The state check
    // (named by PostgreSQL after the column) is replaced in place; the new column needs no rewrite.
    // Building idx_jobs_labelled reads jobs once and blocks writes to it meanwhile.
    version: 24,
    name: "worker drain and unroutable jobs",
    sql: `
ALTER TABLE {{schema}}.workers
  DROP CONSTRAINT workers_state_check,
  ADD CONSTRAINT workers_state_check CHECK (state IN ('active', 'draining', 'stale', 'left')),
  ADD COLUMN drain_deadline bigint;
DROP INDEX {{schema}}.idx_workers_heartbeat;
CREATE INDEX idx_workers_heartbeat ON {{schema}}.workers (tenant_id, last_heartbeat_at) WHERE state IN ('active', 'draining');
CREATE INDEX idx_jobs_labelled ON {{schema}}.jobs (tenant_id, id) WHERE state = 'waiting' AND required_labels IS NOT NULL;
`,
  },
  {
    // What a worker says about itself when it registers (SQLite migration 25). No rewrite.
    version: 25,
    name: "worker details",
    sql: `
ALTER TABLE {{schema}}.workers
  ADD COLUMN name text,
  ADD COLUMN version text,
  ADD COLUMN host text,
  ADD COLUMN concurrency bigint;
`,
  },
  {
    // Worker quotas (SQLite migration 26; NULL: the deployment's default). No rewrite.
    version: 26,
    name: "worker quotas",
    sql: `
ALTER TABLE {{schema}}.tenants
  ADD COLUMN max_workers bigint CHECK (max_workers >= 0),
  ADD COLUMN max_labels_per_job bigint CHECK (max_labels_per_job BETWEEN 0 AND 32);
`,
  },
  {
    // Indexes for worker rows that pile up (SQLite migration 27). Small: workers only.
    version: 27,
    name: "worker retention indexes",
    sql: `
CREATE INDEX idx_workers_active ON {{schema}}.workers (tenant_id, id) WHERE state = 'active';
CREATE INDEX idx_workers_gone ON {{schema}}.workers (tenant_id, state, state_changed_at) WHERE state IN ('stale', 'left');
`,
  },
  {
    // The worker list by state (SQLite migration 28). Small: workers only.
    version: 28,
    name: "worker list index",
    sql: `
CREATE INDEX idx_workers_state ON {{schema}}.workers (tenant_id, state, id);
`,
  },
  {
    // Job deadlines (SQLite migration 29). Adding a nullable column without a default changes no
    // row. The index holds only jobs with a deadline that could still be claimed (none, at first),
    // but building it reads the table once while writes to jobs wait: on a very large jobs table,
    // run `conveyor migrate` at a quiet time.
    version: 29,
    name: "job deadlines",
    sql: `
ALTER TABLE {{schema}}.jobs ADD COLUMN expires_at bigint, ADD COLUMN expire_after_ms bigint;
ALTER TABLE {{schema}}.queues ADD COLUMN default_expire_after_ms bigint NOT NULL DEFAULT 0;
CREATE INDEX idx_jobs_expiring ON {{schema}}.jobs (tenant_id, expires_at, id) WHERE state IN ('waiting', 'delayed') AND expires_at IS NOT NULL;
CREATE INDEX idx_jobs_expired ON {{schema}}.jobs (tenant_id) WHERE state = 'expired';
-- Retention deletes expired jobs: its indexes cover them.
DROP INDEX {{schema}}.idx_jobs_finished;
CREATE INDEX idx_jobs_finished ON {{schema}}.jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'cancelled', 'expired');
DROP INDEX {{schema}}.idx_jobs_retention;
CREATE INDEX idx_jobs_retention ON {{schema}}.jobs (tenant_id, queue, state, finished_at, id) WHERE state IN ('completed', 'cancelled', 'dead', 'expired');
ALTER TABLE {{schema}}.batches ADD COLUMN jobs_expired bigint NOT NULL DEFAULT 0 CHECK (jobs_expired >= 0);
`,
  },
  {
    // Concurrency groups (SQLite migration 30; docs/concurrency-groups.md). The key column is
    // nullable without a default, so adding it doesn't rewrite jobs; building the partial index
    // reads jobs once and blocks writes to it meanwhile. group_limits is new, so its tenant_id is
    // NOT NULL from the start (no default to drop), with the same check and trigger as the tables
    // of migration 11. Keys and queue names compare in byte order ("C"), as in SQLite.
    version: 30,
    name: "concurrency groups",
    sql: `
ALTER TABLE {{schema}}.jobs ADD COLUMN concurrency_key text COLLATE "C";
CREATE INDEX idx_jobs_concurrency_active ON {{schema}}.jobs (tenant_id, queue, concurrency_key)
  WHERE state = 'active' AND concurrency_key IS NOT NULL;
CREATE TABLE {{schema}}.group_limits (
  queue text COLLATE "C" NOT NULL,
  concurrency_key text COLLATE "C" NOT NULL CHECK (concurrency_key <> ''),
  max_active bigint NOT NULL CHECK (max_active >= 1),
  created_at bigint NOT NULL,
  updated_at bigint NOT NULL,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT group_limits_tenant_id_not_empty CHECK (tenant_id <> ''),
  PRIMARY KEY (tenant_id, queue, concurrency_key)
);
CREATE TRIGGER group_limits_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.group_limits
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
`,
  },
  {
    // Schedule keys and held jobs (SQLite migration 31). The column is nullable without a default
    // (no rewrite); building the partial index reads jobs once and blocks writes to it meanwhile.
    version: 31,
    name: "schedule keys and held jobs",
    sql: `
ALTER TABLE {{schema}}.schedules ADD COLUMN concurrency_key text COLLATE "C";
CREATE INDEX idx_jobs_concurrency_waiting ON {{schema}}.jobs (tenant_id, queue, concurrency_key)
  WHERE state = 'waiting' AND concurrency_key IS NOT NULL;
`,
  },
  {
    // Job tags (SQLite migration 32; docs/tags.md): a JSON array of distinct tags, '[]' for none.
    // A constant default: existing rows are not rewritten. Not compared or sorted (a lookup table
    // will be, when filtering by tag is added), so no collation.
    version: 32,
    name: "job tags",
    sql: `
ALTER TABLE {{schema}}.jobs ADD COLUMN tags text NOT NULL DEFAULT '[]';
`,
  },
  {
    // Job tag indexes (SQLite migration 33; docs/tags.md): one per tag slot, only over jobs with a
    // k-th tag, keyed (tenant_id, tag, id). The expression must be written the same way in
    // PostgresTenantStore.listJobs for the planner to use the index. Built inside the migration's
    // transaction (CREATE INDEX CONCURRENTLY can't be), which blocks writes to jobs while it runs.
    version: 33,
    name: "job tag indexes",
    sql: `
CREATE INDEX idx_jobs_tag_0 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 0), id) WHERE ((tags::json) ->> 0) IS NOT NULL;
CREATE INDEX idx_jobs_tag_1 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 1), id) WHERE ((tags::json) ->> 1) IS NOT NULL;
CREATE INDEX idx_jobs_tag_2 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 2), id) WHERE ((tags::json) ->> 2) IS NOT NULL;
CREATE INDEX idx_jobs_tag_3 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 3), id) WHERE ((tags::json) ->> 3) IS NOT NULL;
CREATE INDEX idx_jobs_tag_4 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 4), id) WHERE ((tags::json) ->> 4) IS NOT NULL;
CREATE INDEX idx_jobs_tag_5 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 5), id) WHERE ((tags::json) ->> 5) IS NOT NULL;
CREATE INDEX idx_jobs_tag_6 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 6), id) WHERE ((tags::json) ->> 6) IS NOT NULL;
CREATE INDEX idx_jobs_tag_7 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 7), id) WHERE ((tags::json) ->> 7) IS NOT NULL;
CREATE INDEX idx_jobs_tag_8 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 8), id) WHERE ((tags::json) ->> 8) IS NOT NULL;
CREATE INDEX idx_jobs_tag_9 ON {{schema}}.jobs (tenant_id, ((tags::json) ->> 9), id) WHERE ((tags::json) ->> 9) IS NOT NULL;
`,
  },
  {
    // Schedule tags (SQLite migration 34; docs/tags.md): the tags every job of the schedule gets,
    // a JSON array, '[]' for none. A constant default: existing rows are not rewritten.
    version: 34,
    name: "schedule tags",
    sql: `
ALTER TABLE {{schema}}.schedules ADD COLUMN tags text NOT NULL DEFAULT '[]';
`,
  },
  {
    // Webhook tag filters (SQLite migration 35; docs/tags.md): the tags a webhook's events must
    // carry, a JSON array, '[]' for none, and how they match. Constant defaults: existing rows are
    // not rewritten (the CHECK reads them once; webhooks are few).
    version: 35,
    name: "webhook tag filters",
    sql: `
ALTER TABLE {{schema}}.webhooks ADD COLUMN tags text NOT NULL DEFAULT '[]';
ALTER TABLE {{schema}}.webhooks ADD COLUMN tag_match text NOT NULL DEFAULT 'all' CHECK (tag_match IN ('all', 'any'));
`,
  },
  {
    // Archive tags (SQLite migration 36; docs/tags.md): the archive keeps a job's tags, and a restore
    // puts them back. '[]' for every row archived before; a constant default, so no rewrite.
    version: 36,
    name: "archive tags",
    sql: `
ALTER TABLE {{schema}}.job_archive ADD COLUMN tags text NOT NULL DEFAULT '[]';
`,
  },
  {
    // Job logs (SQLite migration 37, docs/job-logs.md): the same tables, keys and triggers. The
    // counters are kept by a statement-level trigger here, which adds a whole multi-row INSERT's
    // lines to their attempts and tenants in one UPDATE each (a row-level one would update the
    // same counter rows once per line). Giving an attempt's bytes back when it is deleted is per
    // row: its job's ON DELETE CASCADE deletes it one parent row at a time anyway.
    version: 37,
    name: "job logs",
    sql: `
CREATE TABLE {{schema}}.job_logs (
  job_id text COLLATE "C" NOT NULL REFERENCES {{schema}}.jobs(id) ON DELETE CASCADE,
  seq bigint NOT NULL CHECK (seq > 0),
  attempt bigint NOT NULL CHECK (attempt > 0),
  at bigint NOT NULL,
  level text COLLATE "C" NOT NULL CHECK (level IN ('debug', 'info', 'warn', 'error')),
  message text NOT NULL,
  fields text,
  bytes bigint NOT NULL CHECK (bytes > 0),
  PRIMARY KEY (job_id, seq)
);
CREATE INDEX idx_job_logs_attempt ON {{schema}}.job_logs (job_id, attempt, seq);
CREATE TABLE {{schema}}.job_log_attempts (
  job_id text COLLATE "C" NOT NULL REFERENCES {{schema}}.jobs(id) ON DELETE CASCADE,
  attempt bigint NOT NULL CHECK (attempt > 0),
  job_attempt bigint NOT NULL,
  started_at bigint,
  lease_key text COLLATE "C" NOT NULL,
  lines bigint NOT NULL DEFAULT 0,
  bytes bigint NOT NULL DEFAULT 0,
  dropped bigint NOT NULL DEFAULT 0,
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT job_log_attempts_tenant_id_not_empty CHECK (tenant_id <> ''),
  PRIMARY KEY (job_id, attempt)
);
CREATE TABLE {{schema}}.job_log_usage (
  tenant_id text COLLATE "C" NOT NULL PRIMARY KEY CONSTRAINT job_log_usage_tenant_id_not_empty CHECK (tenant_id <> ''),
  bytes bigint NOT NULL DEFAULT 0
);
CREATE FUNCTION {{schema}}.job_logs_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'job_logs is append-only' USING ERRCODE = 'check_violation';
END
$$;
CREATE TRIGGER job_logs_append_only BEFORE UPDATE ON {{schema}}.job_logs
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.job_logs_append_only();
CREATE FUNCTION {{schema}}.job_logs_counted() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  WITH added AS (
    SELECT job_id, attempt, count(*) AS lines, sum(bytes) AS bytes FROM new_lines GROUP BY job_id, attempt
  ), counted AS (
    UPDATE {{schema}}.job_log_attempts a SET lines = a.lines + added.lines, bytes = a.bytes + added.bytes
      FROM added WHERE a.job_id = added.job_id AND a.attempt = added.attempt
    RETURNING a.tenant_id, added.bytes
  )
  UPDATE {{schema}}.job_log_usage u SET bytes = u.bytes + t.bytes
    FROM (SELECT tenant_id, sum(bytes) AS bytes FROM counted GROUP BY tenant_id) t
   WHERE u.tenant_id = t.tenant_id;
  RETURN NULL;
END
$$;
CREATE TRIGGER job_logs_counted AFTER INSERT ON {{schema}}.job_logs
  REFERENCING NEW TABLE AS new_lines FOR EACH STATEMENT EXECUTE FUNCTION {{schema}}.job_logs_counted();
CREATE FUNCTION {{schema}}.job_log_attempts_released() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  UPDATE {{schema}}.job_log_usage SET bytes = bytes - OLD.bytes WHERE tenant_id = OLD.tenant_id;
  RETURN OLD;
END
$$;
CREATE TRIGGER job_log_attempts_released AFTER DELETE ON {{schema}}.job_log_attempts
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.job_log_attempts_released();
CREATE TRIGGER job_log_attempts_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.job_log_attempts
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
`,
  },
  {
    // Job log level counts (SQLite migration 38): the counting trigger's function counts each
    // level too (the trigger itself stays).
    version: 38,
    name: "job log level counts",
    sql: `
ALTER TABLE {{schema}}.job_log_attempts
  ADD COLUMN debug_lines bigint NOT NULL DEFAULT 0,
  ADD COLUMN info_lines bigint NOT NULL DEFAULT 0,
  ADD COLUMN warn_lines bigint NOT NULL DEFAULT 0,
  ADD COLUMN error_lines bigint NOT NULL DEFAULT 0;
UPDATE {{schema}}.job_log_attempts a SET debug_lines = c.debug, info_lines = c.info, warn_lines = c.warn, error_lines = c.error
  FROM (SELECT job_id, attempt,
               count(*) FILTER (WHERE level = 'debug') AS debug, count(*) FILTER (WHERE level = 'info') AS info,
               count(*) FILTER (WHERE level = 'warn') AS warn, count(*) FILTER (WHERE level = 'error') AS error
          FROM {{schema}}.job_logs GROUP BY job_id, attempt) c
 WHERE a.job_id = c.job_id AND a.attempt = c.attempt;
CREATE OR REPLACE FUNCTION {{schema}}.job_logs_counted() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  WITH added AS (
    SELECT job_id, attempt, count(*) AS lines, sum(bytes) AS bytes,
           count(*) FILTER (WHERE level = 'debug') AS debug, count(*) FILTER (WHERE level = 'info') AS info,
           count(*) FILTER (WHERE level = 'warn') AS warn, count(*) FILTER (WHERE level = 'error') AS error
      FROM new_lines GROUP BY job_id, attempt
  ), counted AS (
    UPDATE {{schema}}.job_log_attempts a SET lines = a.lines + added.lines, bytes = a.bytes + added.bytes,
           debug_lines = a.debug_lines + added.debug, info_lines = a.info_lines + added.info,
           warn_lines = a.warn_lines + added.warn, error_lines = a.error_lines + added.error
      FROM added WHERE a.job_id = added.job_id AND a.attempt = added.attempt
    RETURNING a.tenant_id, added.bytes
  )
  UPDATE {{schema}}.job_log_usage u SET bytes = u.bytes + t.bytes
    FROM (SELECT tenant_id, sum(bytes) AS bytes FROM counted GROUP BY tenant_id) t
   WHERE u.tenant_id = t.tenant_id;
  RETURN NULL;
END
$$;
`,
  },
  {
    // Job log retention (SQLite migration 39). Building idx_jobs_ended holds a lock that blocks
    // writes to jobs while it runs.
    version: 39,
    name: "job log retention",
    sql: `
ALTER TABLE {{schema}}.job_log_attempts ADD COLUMN pruned_at bigint;
ALTER TABLE {{schema}}.job_log_usage
  ADD COLUMN pruned_through_at bigint,
  ADD COLUMN pruned_through_id text COLLATE "C";
CREATE INDEX idx_jobs_ended ON {{schema}}.jobs (tenant_id, finished_at, id) WHERE state IN ('completed', 'dead', 'cancelled', 'expired');
CREATE OR REPLACE FUNCTION {{schema}}.job_log_attempts_released() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.pruned_at IS NULL THEN
    UPDATE {{schema}}.job_log_usage SET bytes = bytes - OLD.bytes WHERE tenant_id = OLD.tenant_id;
  END IF;
  RETURN OLD;
END
$$;
CREATE FUNCTION {{schema}}.job_log_attempts_pruned() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.pruned_at IS NULL AND NEW.pruned_at IS NOT NULL THEN
    UPDATE {{schema}}.job_log_usage SET bytes = bytes - OLD.bytes WHERE tenant_id = OLD.tenant_id;
  END IF;
  RETURN NULL;
END
$$;
CREATE TRIGGER job_log_attempts_pruned AFTER UPDATE OF pruned_at ON {{schema}}.job_log_attempts
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.job_log_attempts_pruned();
`,
  },
  {
    // Per-tenant job log caps, and job log metrics (SQLite migration 40).
    version: 40,
    name: "per-tenant job log caps and job log metrics",
    sql: `
ALTER TABLE {{schema}}.tenants
  ADD COLUMN job_log_max_line_bytes bigint CHECK (job_log_max_line_bytes > 0),
  ADD COLUMN job_log_max_attempt_bytes bigint CHECK (job_log_max_attempt_bytes > 0),
  ADD COLUMN job_log_max_job_bytes bigint CHECK (job_log_max_job_bytes > 0),
  ADD COLUMN job_log_max_tenant_bytes bigint CHECK (job_log_max_tenant_bytes > 0);
ALTER TABLE {{schema}}.job_log_attempts ADD COLUMN capped bigint NOT NULL DEFAULT 0;
ALTER TABLE {{schema}}.job_log_usage
  ADD COLUMN lines bigint NOT NULL DEFAULT 0,
  ADD COLUMN dropped_total bigint NOT NULL DEFAULT 0,
  ADD COLUMN pruned_total bigint NOT NULL DEFAULT 0,
  ADD COLUMN capped_jobs bigint NOT NULL DEFAULT 0;
UPDATE {{schema}}.job_log_usage u SET
  lines = (SELECT COALESCE(sum(a.lines), 0) FROM {{schema}}.job_log_attempts a WHERE a.tenant_id = u.tenant_id AND a.pruned_at IS NULL),
  dropped_total = (SELECT COALESCE(sum(a.dropped), 0) FROM {{schema}}.job_log_attempts a WHERE a.tenant_id = u.tenant_id),
  pruned_total = (SELECT COALESCE(sum(a.lines), 0) FROM {{schema}}.job_log_attempts a WHERE a.tenant_id = u.tenant_id AND a.pruned_at IS NOT NULL);
CREATE OR REPLACE FUNCTION {{schema}}.job_logs_counted() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  WITH added AS (
    SELECT job_id, attempt, count(*) AS lines, sum(bytes) AS bytes,
           count(*) FILTER (WHERE level = 'debug') AS debug, count(*) FILTER (WHERE level = 'info') AS info,
           count(*) FILTER (WHERE level = 'warn') AS warn, count(*) FILTER (WHERE level = 'error') AS error
      FROM new_lines GROUP BY job_id, attempt
  ), counted AS (
    UPDATE {{schema}}.job_log_attempts a SET lines = a.lines + added.lines, bytes = a.bytes + added.bytes,
           debug_lines = a.debug_lines + added.debug, info_lines = a.info_lines + added.info,
           warn_lines = a.warn_lines + added.warn, error_lines = a.error_lines + added.error
      FROM added WHERE a.job_id = added.job_id AND a.attempt = added.attempt
    RETURNING a.tenant_id, added.lines, added.bytes
  )
  UPDATE {{schema}}.job_log_usage u SET bytes = u.bytes + t.bytes, lines = u.lines + t.lines
    FROM (SELECT tenant_id, sum(lines) AS lines, sum(bytes) AS bytes FROM counted GROUP BY tenant_id) t
   WHERE u.tenant_id = t.tenant_id;
  RETURN NULL;
END
$$;
CREATE OR REPLACE FUNCTION {{schema}}.job_log_attempts_released() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.pruned_at IS NULL THEN
    UPDATE {{schema}}.job_log_usage SET bytes = bytes - OLD.bytes, lines = lines - OLD.lines WHERE tenant_id = OLD.tenant_id;
  END IF;
  RETURN OLD;
END
$$;
CREATE OR REPLACE FUNCTION {{schema}}.job_log_attempts_pruned() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.pruned_at IS NULL AND NEW.pruned_at IS NOT NULL THEN
    UPDATE {{schema}}.job_log_usage SET bytes = bytes - OLD.bytes, lines = lines - OLD.lines, pruned_total = pruned_total + OLD.lines
     WHERE tenant_id = OLD.tenant_id;
  END IF;
  RETURN NULL;
END
$$;
CREATE FUNCTION {{schema}}.job_log_attempts_dropped() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.dropped <> OLD.dropped OR NEW.capped <> OLD.capped THEN
    UPDATE {{schema}}.job_log_usage SET dropped_total = dropped_total + (NEW.dropped - OLD.dropped),
           capped_jobs = capped_jobs + CASE WHEN OLD.capped = 0 AND NEW.capped > 0
             AND NOT EXISTS (SELECT 1 FROM {{schema}}.job_log_attempts o WHERE o.job_id = NEW.job_id AND o.attempt <> NEW.attempt AND o.capped > 0)
             THEN 1 ELSE 0 END
     WHERE tenant_id = NEW.tenant_id;
  END IF;
  RETURN NULL;
END
$$;
CREATE TRIGGER job_log_attempts_dropped AFTER UPDATE OF dropped, capped ON {{schema}}.job_log_attempts
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.job_log_attempts_dropped();
`,
  },
  {
    // Circuit breakers (SQLite migration 41): the settings on queues (all NULL: no breaker), the
    // state in a row of its own, which every counted outcome locks and updates.
    version: 41,
    name: "circuit breakers",
    sql: `
ALTER TABLE {{schema}}.queues
  ADD COLUMN breaker_failure_rate double precision,
  ADD COLUMN breaker_min_calls bigint,
  ADD COLUMN breaker_window_ms bigint,
  ADD COLUMN breaker_cooldown_ms bigint,
  ADD COLUMN breaker_max_cooldown_ms bigint,
  ADD COLUMN breaker_probes bigint;
CREATE TABLE {{schema}}.queue_breakers (
  tenant_id text COLLATE "C" NOT NULL CONSTRAINT queue_breakers_tenant_id_not_empty CHECK (tenant_id <> ''),
  queue text COLLATE "C" NOT NULL,
  state text COLLATE "C" NOT NULL CONSTRAINT queue_breakers_state_check CHECK (state IN ('closed', 'open', 'forced_open')),
  since bigint NOT NULL,
  open_until bigint,
  cooldown_ms bigint,
  window_start bigint NOT NULL,
  calls bigint NOT NULL,
  failures bigint NOT NULL,
  prev_calls bigint NOT NULL,
  prev_failures bigint NOT NULL,
  probe_successes bigint NOT NULL,
  updated_at bigint NOT NULL,
  PRIMARY KEY (tenant_id, queue)
);
CREATE TRIGGER queue_breakers_tenant_immutable BEFORE UPDATE OF tenant_id ON {{schema}}.queue_breakers
  FOR EACH ROW EXECUTE FUNCTION {{schema}}.tenant_id_immutable();
`,
  },
  {
    // SQLite migration 42: queue hours (see there). A nullable column without a default: only the
    // catalog changes, no row is rewritten and the lock is held only for that.
    version: 42,
    name: "queue hours",
    sql: `
ALTER TABLE {{schema}}.queues ADD COLUMN hours text;
`,
  },
]);

/** Where the runner records applied migrations (the same columns as SQLite's). */
export const PG_SCHEMA_MIGRATIONS = `
CREATE TABLE IF NOT EXISTS {{schema}}.schema_migrations (
  version integer PRIMARY KEY,
  name text NOT NULL,
  checksum text NOT NULL,
  -- ms since the epoch; NULL for a migration recorded after it was applied
  applied_at bigint
)`;

export function withSchema(sql: string, quotedSchema: string): string {
  return sql.replaceAll(SCHEMA_TOKEN, quotedSchema);
}
