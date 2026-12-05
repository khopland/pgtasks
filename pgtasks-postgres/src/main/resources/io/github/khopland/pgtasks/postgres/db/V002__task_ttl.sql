-- Task TTL / deadline: optional expires_at on unfinished tasks, plus the 'expired' outcome.
ALTER TYPE ${pgtasks_schema}.task_outcome ADD VALUE IF NOT EXISTS 'expired';

ALTER TABLE ${pgtasks_schema}.queue
    ADD COLUMN expires_at timestamptz;

-- Sweeping expired unfinished tasks in housekeeping, oldest expiry first.
-- Partial so tasks without a deadline (the common case) pay zero index overhead.
CREATE INDEX queue_expires_idx ON ${pgtasks_schema}.queue (expires_at)
    WHERE expires_at IS NOT NULL AND state <> 'active';

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 2, 1)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
