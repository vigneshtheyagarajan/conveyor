-- Roll a SQLite database back from schema version 42 (queue hours) to version 41.
-- docs/upgrading.md, "Migration 42 (queue hours)". Stop every Conveyor process first and back up
-- the data. One transaction: all of it, or nothing. It LOSES every queue's hours, so every queue
-- hands out jobs at any time again (unless paused). The jobs are untouched. The queue.opened and
-- queue.closed entries of the event log stay as history.
BEGIN IMMEDIATE;
ALTER TABLE queues DROP COLUMN hours;
DELETE FROM schema_migrations WHERE version = 42;
PRAGMA user_version = 41;
COMMIT;
