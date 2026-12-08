-- Roll a SQLite database back from schema version 20 (per-queue retention, the job archive, audit
-- details) to version 17. docs/upgrading.md, "The retention migrations". Stop every Conveyor process
-- first and back up the data. One transaction: all of it, or nothing. It LOSES the job archive, the
-- queues' retention settings, the audit entries' details and the retention metrics.
BEGIN IMMEDIATE;
ALTER TABLE audit_log DROP COLUMN details;
DROP TABLE job_archive;
ALTER TABLE queues DROP COLUMN archive;
DROP INDEX idx_jobs_retention;
ALTER TABLE queues DROP COLUMN completed_max_age_ms;
ALTER TABLE queues DROP COLUMN cancelled_max_age_ms;
ALTER TABLE queues DROP COLUMN dead_max_age_ms;
ALTER TABLE queues DROP COLUMN completed_max_count;
ALTER TABLE queues DROP COLUMN cancelled_max_count;
ALTER TABLE queues DROP COLUMN dead_max_count;
DELETE FROM metric_samples WHERE name IN ('conveyor_jobs_deleted_total', 'conveyor_jobs_archived_total',
  'conveyor_jobs_replayed_total', 'conveyor_jobs_purged_total', 'conveyor_archive_purged_total',
  'conveyor_jobs_restored_total', 'conveyor_archive_jobs');
DELETE FROM schema_migrations WHERE version >= 18;
PRAGMA user_version = 17;
COMMIT;
