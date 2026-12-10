-- Roll a PostgreSQL database back from schema version 41 (circuit breakers) to version 40.
-- docs/upgrading.md, "Migration 41 (circuit breakers)". With the schema's name in place of {{schema}}:
--   sed 's/{{schema}}/conveyor/g' scripts/rollback/41-to-40.postgres.sql | psql "$CONVEYOR_DATABASE_URL"
-- Stop every Conveyor process first and back up the data. One transaction: all of it, or nothing. It
-- LOSES every queue's circuit breaker: its settings and its state (queue_breakers), so every queue
-- runs without one. The jobs are untouched. The queue.breaker_opened and queue.breaker_closed entries
-- of the event log stay as history.
BEGIN;
DROP TABLE {{schema}}.queue_breakers;
ALTER TABLE {{schema}}.queues
  DROP COLUMN breaker_failure_rate,
  DROP COLUMN breaker_min_calls,
  DROP COLUMN breaker_window_ms,
  DROP COLUMN breaker_cooldown_ms,
  DROP COLUMN breaker_max_cooldown_ms,
  DROP COLUMN breaker_probes;
DELETE FROM {{schema}}.schema_migrations WHERE version = 41;
COMMIT;
