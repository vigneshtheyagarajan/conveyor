-- Roll a SQLite database back from schema version 41 (circuit breakers) to version 40.
-- docs/upgrading.md, "Migration 41 (circuit breakers)". Stop every Conveyor process first and back up
-- the data. One transaction: all of it, or nothing. It LOSES every queue's circuit breaker: its
-- settings and its state (queue_breakers), so every queue runs without one. The jobs are untouched.
-- The queue.breaker_opened and queue.breaker_closed entries of the event log stay as history.
BEGIN IMMEDIATE;
DROP TABLE queue_breakers;
ALTER TABLE queues DROP COLUMN breaker_probes;
ALTER TABLE queues DROP COLUMN breaker_max_cooldown_ms;
ALTER TABLE queues DROP COLUMN breaker_cooldown_ms;
ALTER TABLE queues DROP COLUMN breaker_window_ms;
ALTER TABLE queues DROP COLUMN breaker_min_calls;
ALTER TABLE queues DROP COLUMN breaker_failure_rate;
DELETE FROM schema_migrations WHERE version = 41;
PRAGMA user_version = 40;
COMMIT;
