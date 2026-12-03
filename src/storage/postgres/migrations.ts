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
    // The event log (SQLite migration 10). Here position is assigned after commit by
    // PostgresStore.sequenceEvents: identity values are drawn at insert, and transactions commit
    // in any order, so ids are not the order in which events become visible. Rows waiting for a
    // position are found through idx_events_unsequenced.
    version: 10,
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
  at bigint NOT NULL
);
CREATE INDEX idx_events_unsequenced ON {{schema}}.events (id) WHERE position IS NULL;
CREATE TABLE {{schema}}.event_sequence (
  id bigint PRIMARY KEY CHECK (id = 1),
  last_position bigint NOT NULL
);
CREATE TABLE {{schema}}.event_consumers (
  name text COLLATE "C" PRIMARY KEY,
  position bigint NOT NULL DEFAULT 0,
  updated_at bigint NOT NULL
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
  name text COLLATE "C" NOT NULL,
  queue text COLLATE "C" NOT NULL,
  labels text COLLATE "C" NOT NULL,
  le text COLLATE "C" NOT NULL,
  value double precision NOT NULL,
  PRIMARY KEY (name, queue, labels, le)
);
CREATE INDEX idx_deliveries_order ON {{schema}}.webhook_deliveries (webhook_id, order_key, seq) WHERE status = 'pending';
-- Flow verdicts not delivered yet: into the log (SQLite migration 10); the sequencer numbers them.
INSERT INTO {{schema}}.events (uid, type, job_id, flow_id, order_key, data, at)
  SELECT gen_random_uuid()::text, event, job_id, flow_id, 'flow:' || flow_id,
         json_build_object('flowId', flow_id, 'event', event, 'reason', reason, 'jobId', job_id, 'at', at)::text, at
    FROM {{schema}}.flow_events WHERE dispatched_at IS NULL ORDER BY at, flow_id;
UPDATE {{schema}}.flow_events SET dispatched_at = at WHERE dispatched_at IS NULL;
DROP INDEX {{schema}}.idx_flow_events_pending;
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
