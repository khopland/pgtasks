-- pgtasks schema, version 5: per-identifier last output carry-over. Released files are never
-- edited (docs/operations.md, "Changing the schema"); SchemaFreezeTest pins this one once it ships.
--
-- Topics with keepLastOutput enabled record each identifier's latest non-null success output here
-- and read it back on the next claim, even after finished task rows are purged. Nodes of earlier
-- versions still run against it, so compatible_from stays 1, but they neither write nor read this
-- table: enable keepLastOutput once every node runs this version.

CREATE TABLE ${pgtasks_schema}.identifier_state (
    topic_id     integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id) ON DELETE CASCADE,
    identifier   text NOT NULL,
    last_output  text,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic_id, identifier)
);

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 5, 1)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
