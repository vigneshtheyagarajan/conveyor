-- Roll a SQLite database back from schema version 28 (the worker registry, migrations 22 to 28) to
-- version 21. docs/upgrading.md, "The worker registry migrations (22 to 28)". Stop every Conveyor
-- process first and back up the data. One transaction: all of it, or nothing. It LOSES the registry
-- (every worker row), the labels jobs and archived jobs require (the jobs stay, and are then claimed
-- by any worker), the tenants' worker and label quotas and the worker metrics. The worker.* entries
-- of the audit log and the event log stay as history.
BEGIN IMMEDIATE;
DROP INDEX idx_jobs_labelled;
DROP INDEX idx_jobs_worker;
DROP TABLE workers;
DROP INDEX idx_jobs_claim;
ALTER TABLE jobs DROP COLUMN required_labels;
CREATE INDEX idx_jobs_claim ON jobs (tenant_id, queue, state, group_key, priority DESC, run_at, id);
ALTER TABLE job_archive DROP COLUMN required_labels;
ALTER TABLE tenants DROP COLUMN max_workers;
ALTER TABLE tenants DROP COLUMN max_labels_per_job;
DELETE FROM metric_samples WHERE name = 'conveyor_worker_jobs_released_total';
DELETE FROM schema_migrations WHERE version >= 22;
PRAGMA user_version = 21;
COMMIT;
