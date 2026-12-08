-- Roll a PostgreSQL database back from schema version 28 (the worker registry, migrations 22 to 28)
-- to version 21. docs/upgrading.md, "The worker registry migrations (22 to 28)". With the schema's
-- name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/28-to-21.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES the registry (every worker row), the labels jobs and archived jobs require (the jobs stay,
-- and are then claimed by any worker), the tenants' worker and label quotas and the worker metrics.
-- The worker.* entries of the audit log and the event log stay as history.
BEGIN;
DROP INDEX {{schema}}.idx_jobs_labelled;
DROP INDEX {{schema}}.idx_jobs_worker;
DROP TABLE {{schema}}.workers;
ALTER TABLE {{schema}}.jobs DROP COLUMN required_labels;
ALTER TABLE {{schema}}.job_archive DROP COLUMN required_labels;
ALTER TABLE {{schema}}.tenants DROP COLUMN max_workers, DROP COLUMN max_labels_per_job;
DELETE FROM {{schema}}.metric_samples WHERE name = 'conveyor_worker_jobs_released_total';
DELETE FROM {{schema}}.schema_migrations WHERE version >= 22;
COMMIT;
