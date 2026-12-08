-- Roll a PostgreSQL database back from schema version 36 (job tags) to version 31.
-- docs/upgrading.md, "The tag migrations (32 to 36)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/36-to-31.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It LOSES
-- every job's, schedule's and archived job's tags and every webhook's tag filter. The job.tag, job.untag and
-- jobs.bulk_* audit entries and the tags the events recorded stay as history (version 31 never reads them).
BEGIN;
DROP INDEX {{schema}}.idx_jobs_tag_0, {{schema}}.idx_jobs_tag_1, {{schema}}.idx_jobs_tag_2, {{schema}}.idx_jobs_tag_3, {{schema}}.idx_jobs_tag_4, {{schema}}.idx_jobs_tag_5, {{schema}}.idx_jobs_tag_6, {{schema}}.idx_jobs_tag_7, {{schema}}.idx_jobs_tag_8, {{schema}}.idx_jobs_tag_9;
ALTER TABLE {{schema}}.job_archive DROP COLUMN tags;
ALTER TABLE {{schema}}.webhooks DROP COLUMN tag_match, DROP COLUMN tags;
ALTER TABLE {{schema}}.schedules DROP COLUMN tags;
ALTER TABLE {{schema}}.jobs DROP COLUMN tags;
DELETE FROM {{schema}}.schema_migrations WHERE version IN (32, 33, 34, 35, 36);
COMMIT;
