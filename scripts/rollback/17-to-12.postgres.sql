-- Roll a PostgreSQL schema back from schema version 17 (priority aging, fair claiming, audited
-- queue changes) to version 12, for the release before them. docs/upgrading.md, "Rolling back".
--
-- Stop every Conveyor process first and back up the schema (pg_dump -n <schema>). Then, with the
-- schema's name in place of {{schema}} (quoted if it needs quotes):
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/17-to-12.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- One transaction: all of it, or nothing. It LOSES what only versions 13-17 can hold: each job's
-- group, the queues' rate-limit buckets, per-group limits and aging, the group turns, the
-- `changes` of queue.update audit entries, and the claim metrics. Dropping columns is quick here
-- (no rewrite); rebuilding idx_jobs_claim reads every waiting job and blocks writes to jobs while
-- it runs.
BEGIN;
-- 17: audited queue changes
ALTER TABLE {{schema}}.audit_log DROP COLUMN changes;
-- 16 and 15: priority aging, per-group limits
ALTER TABLE {{schema}}.queues
  DROP COLUMN aging_ms,
  DROP COLUMN group_concurrency,
  DROP COLUMN group_rate_limit_max,
  DROP COLUMN group_rate_limit_interval_ms;
DROP INDEX {{schema}}.idx_jobs_group_active;
-- 14: job groups (the claim index as version 12 had it)
DROP TABLE {{schema}}.job_groups;
DROP INDEX {{schema}}.idx_jobs_claim;
ALTER TABLE {{schema}}.jobs DROP COLUMN group_key;
CREATE INDEX idx_jobs_claim ON {{schema}}.jobs (tenant_id, queue, priority DESC, run_at, id) WHERE state = 'waiting';
-- 13: rate limit buckets
DROP TABLE {{schema}}.rate_limit_buckets;
-- The metrics only versions 13-17 count.
DELETE FROM {{schema}}.metric_samples WHERE name IN ('conveyor_jobs_claimed_aged_total', 'conveyor_claims_throttled_total', 'conveyor_claims_group_skipped_total');
DELETE FROM {{schema}}.schema_migrations WHERE version > 12;
COMMIT;
