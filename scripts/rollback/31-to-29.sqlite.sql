-- Roll a SQLite database back from schema version 31 (concurrency groups) to version 29.
-- docs/upgrading.md, "The concurrency group migrations (30, 31)". Stop every Conveyor process first
-- and back up the data. One transaction: all of it, or nothing. It LOSES every group's limit
-- (the group_limits table) and every job's and schedule's concurrency key. The group.limit_set and
-- group.limit_removed events of the event log, and the group_limit.set and group_limit.delete
-- audit entries, stay as history (version 29 never reads them).
BEGIN IMMEDIATE;
DROP INDEX idx_jobs_concurrency_waiting;
ALTER TABLE schedules DROP COLUMN concurrency_key;
DROP TABLE group_limits;
DROP INDEX idx_jobs_concurrency_active;
ALTER TABLE jobs DROP COLUMN concurrency_key;
DELETE FROM schema_migrations WHERE version IN (30, 31);
PRAGMA user_version = 29;
COMMIT;
