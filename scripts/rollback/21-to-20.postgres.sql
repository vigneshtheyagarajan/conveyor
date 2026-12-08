-- Roll a PostgreSQL database back from schema version 21 (batches) to version 20. docs/upgrading.md,
-- "Migration 21 (batches)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/21-to-20.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES the batches (their counts, outcomes and callbacks), every job's batch (the jobs stay), the
-- tenants' batch quotas and the batch metrics. The batch.* entries of the audit log and the event log
-- stay as history.
BEGIN;
DROP TRIGGER jobs_batch_immutable ON {{schema}}.jobs;
DROP TRIGGER jobs_batch_same_tenant ON {{schema}}.jobs;
DROP FUNCTION {{schema}}.jobs_batch_immutable();
DROP FUNCTION {{schema}}.jobs_batch_same_tenant();
DROP INDEX {{schema}}.idx_jobs_batch;
ALTER TABLE {{schema}}.jobs DROP COLUMN batch_id;
ALTER TABLE {{schema}}.job_archive DROP COLUMN batch_id;
ALTER TABLE {{schema}}.tenants DROP COLUMN max_open_batches, DROP COLUMN max_jobs_per_batch;
DROP TABLE {{schema}}.batches;
DELETE FROM {{schema}}.metric_samples WHERE name IN ('conveyor_batches_finished_total', 'conveyor_batch_duration_seconds');
DELETE FROM {{schema}}.schema_migrations WHERE version >= 21;
COMMIT;
