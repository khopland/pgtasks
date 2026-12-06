-- Claim numbers: what a completion is fenced by.
--
-- A completion used to match its task by attempt and node, but the attempt goes down: an uncounted
-- failure gives it back and a revive resets it to 0. So a claim made after a revive could have the
-- same attempt, on the same node, as one from before it, and a handler of the earlier claim still
-- running, past a lapsed heartbeat, would complete the later one. The claim number only ever goes
-- up: each claim takes the next one, and nothing else changes it.
--
-- Not compatible with schema 2 nodes: they would claim without raising it. Stop them before
-- applying this.
ALTER TABLE ${pgtasks_schema}.queue
    ADD COLUMN claims integer NOT NULL DEFAULT 0 CHECK (claims >= 0);

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 3, 3)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
