-- Roll a PostgreSQL database back from schema version 31 (concurrency groups) to version 29.
-- docs/upgrading.md, "The concurrency group migrations (30, 31)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/31-to-29.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES every group's limit (the group_limits table) and every job's and schedule's concurrency key.
-- The group.limit_set and group.limit_removed events of the event log, and the group_limit.set and
-- group_limit.delete audit entries, stay as history (version 29 never reads them).
BEGIN;
DROP INDEX {{schema}}.idx_jobs_concurrency_waiting, {{schema}}.idx_jobs_concurrency_active;
ALTER TABLE {{schema}}.schedules DROP COLUMN concurrency_key;
DROP TABLE {{schema}}.group_limits;
ALTER TABLE {{schema}}.jobs DROP COLUMN concurrency_key;
DELETE FROM {{schema}}.schema_migrations WHERE version IN (30, 31);
COMMIT;
