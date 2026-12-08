-- Roll a SQLite database back from schema version 21 (batches) to version 20. docs/upgrading.md,
-- "Migration 21 (batches)". Stop every Conveyor process first and back up the data. One transaction:
-- all of it, or nothing. It LOSES the batches (their counts, outcomes and callbacks), every job's
-- batch (the jobs stay), the tenants' batch quotas and the batch metrics. The batch.* entries of the
-- audit log and the event log stay as history.
BEGIN IMMEDIATE;
DROP TRIGGER jobs_batch_immutable;
DROP TRIGGER jobs_batch_same_tenant;
DROP INDEX idx_jobs_batch;
ALTER TABLE jobs DROP COLUMN batch_id;
ALTER TABLE job_archive DROP COLUMN batch_id;
ALTER TABLE tenants DROP COLUMN max_open_batches;
ALTER TABLE tenants DROP COLUMN max_jobs_per_batch;
DROP TABLE batches;
DELETE FROM metric_samples WHERE name IN ('conveyor_batches_finished_total', 'conveyor_batch_duration_seconds');
DELETE FROM schema_migrations WHERE version >= 21;
PRAGMA user_version = 20;
COMMIT;
