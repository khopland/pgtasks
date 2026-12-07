-- Task deadlines: an optional expires_at on unfinished tasks, plus the 'expired' outcome.
--
-- Not compatible with 0.3.x nodes: they would claim tasks past their deadline, and their
-- OutcomeRollup can't read the rollups that count expired tasks. Stop them before applying this.
ALTER TYPE ${pgtasks_schema}.task_outcome ADD VALUE IF NOT EXISTS 'expired';

-- When the task expires unless a node claims it first. Claiming clears it: a deadline only
-- applies to work that has not started, so retried and dead-lettered tasks never expire.
ALTER TABLE ${pgtasks_schema}.queue
    ADD COLUMN expires_at timestamptz;

-- Sweeping expired tasks in housekeeping, earliest first. Partial, so tasks without a deadline
-- (the common case) cost the index nothing.
CREATE INDEX queue_expires_idx ON ${pgtasks_schema}.queue (expires_at) WHERE expires_at IS NOT NULL;

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 2, 2)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
