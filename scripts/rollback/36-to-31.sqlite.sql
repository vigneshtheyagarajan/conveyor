-- Roll a SQLite database back from schema version 36 (job tags) to version 31.
-- docs/upgrading.md, "The tag migrations (32 to 36)". Stop every Conveyor process first and back up the data.
-- One transaction: all of it, or nothing. It LOSES every job's, schedule's and archived job's tags and every
-- webhook's tag filter. The job.tag, job.untag and jobs.bulk_* audit entries and the tags the events recorded
-- stay as history (version 31 never reads them).
BEGIN IMMEDIATE;
DROP INDEX idx_jobs_tag_0;
DROP INDEX idx_jobs_tag_1;
DROP INDEX idx_jobs_tag_2;
DROP INDEX idx_jobs_tag_3;
DROP INDEX idx_jobs_tag_4;
DROP INDEX idx_jobs_tag_5;
DROP INDEX idx_jobs_tag_6;
DROP INDEX idx_jobs_tag_7;
DROP INDEX idx_jobs_tag_8;
DROP INDEX idx_jobs_tag_9;
ALTER TABLE job_archive DROP COLUMN tags;
ALTER TABLE webhooks DROP COLUMN tag_match;
ALTER TABLE webhooks DROP COLUMN tags;
ALTER TABLE schedules DROP COLUMN tags;
ALTER TABLE jobs DROP COLUMN tags;
DELETE FROM schema_migrations WHERE version IN (32, 33, 34, 35, 36);
PRAGMA user_version = 31;
COMMIT;
