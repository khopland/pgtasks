-- pgtasks schema, version 4: pausing a topic. Released files are never edited (docs/operations.md,
-- "Changing the schema"); SchemaFreezeTest pins this one once it ships.
--
-- A topic with paused_at set is skipped by every claim until it is resumed; pushes still go in.
-- Nodes of earlier versions still run against it, so compatible_from stays 1, but they don't know
-- the column and go on claiming from a paused topic: pause topics once every node runs this
-- version. Adding a nullable column without a default rewrites nothing.

ALTER TABLE ${pgtasks_schema}.topic ADD COLUMN paused_at timestamptz;

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 4, 1)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
