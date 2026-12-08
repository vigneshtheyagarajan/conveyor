-- Roll a PostgreSQL database back from schema version 20 (per-queue retention, the job archive, audit
-- details) to version 17. docs/upgrading.md, "The retention migrations". With the schema's name in place
-- of {{schema}}: sed 's/{{schema}}/conveyor/g' scripts/rollback/20-to-17.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process
-- first and back up the data. One transaction: all of it, or nothing. It LOSES the job archive, the
-- queues' retention settings, the audit entries' details and the retention metrics.
BEGIN;
ALTER TABLE {{schema}}.audit_log DROP COLUMN details;
DROP TABLE {{schema}}.job_archive;
DROP INDEX {{schema}}.idx_jobs_retention;
ALTER TABLE {{schema}}.queues DROP COLUMN archive, DROP COLUMN completed_max_age_ms,
  DROP COLUMN cancelled_max_age_ms, DROP COLUMN dead_max_age_ms, DROP COLUMN completed_max_count,
  DROP COLUMN cancelled_max_count, DROP COLUMN dead_max_count;
DELETE FROM {{schema}}.metric_samples WHERE name IN ('conveyor_jobs_deleted_total', 'conveyor_jobs_archived_total',
  'conveyor_jobs_replayed_total', 'conveyor_jobs_purged_total', 'conveyor_archive_purged_total',
  'conveyor_jobs_restored_total', 'conveyor_archive_jobs');
DELETE FROM {{schema}}.schema_migrations WHERE version >= 18;
COMMIT;
