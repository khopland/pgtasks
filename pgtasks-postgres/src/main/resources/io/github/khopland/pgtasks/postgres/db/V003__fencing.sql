-- Fencing tokens that never repeat: claim numbers for completions, and extension data versions
-- for compare-and-set writes.
--
-- A completion used to match its task by attempt and node, but the attempt goes down: an uncounted
-- failure gives it back and a revive resets it to 0. So a claim made after a revive could have the
-- same attempt, on the same node, as one from before it, and a handler of the earlier claim still
-- running, past a lapsed heartbeat, would complete the later one. The claim number only ever goes
-- up: each claim takes the next one, and nothing else changes it.
--
-- An extension data entry's version used to start at 1 whenever its key was written anew, after
-- a delete or once it expired, so a compare-and-set at a version read before the delete matched
-- the new entry. Versions now come from one sequence: a write never gets a version an earlier
-- write of any key had.
--
-- Not compatible with schema 2 nodes: they would claim without raising the claim number, and
-- restart versions at 1. Stop them before applying this.
ALTER TABLE ${pgtasks_schema}.queue
    ADD COLUMN claims integer NOT NULL DEFAULT 0 CHECK (claims >= 0);

CREATE SEQUENCE ${pgtasks_schema}.extension_data_version_seq AS bigint;
SELECT setval('${pgtasks_schema}.extension_data_version_seq',
              coalesce((SELECT max(version) FROM ${pgtasks_schema}.extension_data), 0) + 1, false);

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 3, 3)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
