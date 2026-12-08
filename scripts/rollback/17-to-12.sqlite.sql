-- Roll a SQLite database back from schema version 17 (priority aging, fair claiming, audited
-- queue changes) to version 12, for the release before them. docs/upgrading.md, "Rolling back".
--
-- Stop every Conveyor process first and back up the file. Then:
--   sqlite3 conveyor.db < scripts/rollback/17-to-12.sqlite.sql
-- One transaction: all of it, or nothing. It LOSES what only versions 13-17 can hold: each job's
-- group, the queues' rate-limit buckets, per-group limits and aging, the group turns, the
-- `changes` of queue.update audit entries, and the claim metrics. Dropping jobs.group_key rewrites
-- the jobs table: this takes as long as migration 14 did.
BEGIN IMMEDIATE;
-- 17: audited queue changes
ALTER TABLE audit_log DROP COLUMN changes;
-- 16: priority aging
ALTER TABLE queues DROP COLUMN aging_ms;
-- 15: per-group limits
ALTER TABLE queues DROP COLUMN group_concurrency;
ALTER TABLE queues DROP COLUMN group_rate_limit_max;
ALTER TABLE queues DROP COLUMN group_rate_limit_interval_ms;
-- 14: job groups (the claim index as version 12 had it)
DROP TABLE job_groups;
DROP INDEX idx_jobs_claim;
ALTER TABLE jobs DROP COLUMN group_key;
CREATE INDEX idx_jobs_claim ON jobs (tenant_id, queue, state, priority DESC, run_at, id);
-- 13: rate limit buckets
DROP TABLE rate_limit_buckets;
-- The metrics only versions 13-17 count.
DELETE FROM metric_samples WHERE name IN ('conveyor_jobs_claimed_aged_total', 'conveyor_claims_throttled_total', 'conveyor_claims_group_skipped_total');
DELETE FROM schema_migrations WHERE version > 12;
PRAGMA user_version = 12;
COMMIT;
