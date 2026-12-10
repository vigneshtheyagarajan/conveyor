-- Roll a PostgreSQL database back from schema version 42 (queue hours) to version 41.
-- docs/upgrading.md, "Migration 42 (queue hours)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/42-to-41.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES every queue's hours, so every queue hands out jobs at any time again (unless paused). The
-- jobs are untouched. The queue.opened and queue.closed entries of the event log stay as history.
BEGIN;
ALTER TABLE {{schema}}.queues DROP COLUMN hours;
DELETE FROM {{schema}}.schema_migrations WHERE version = 42;
COMMIT;
