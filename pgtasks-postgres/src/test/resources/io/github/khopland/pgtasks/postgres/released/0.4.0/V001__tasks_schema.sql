-- pgtasks schema, version 1.
--
-- The small, hot queue table holds every unfinished task in full (payload, headers, errors,
-- lineage) and is the only table polling, claiming, retrying, coalescing and ephemeral completion
-- touch. It has no foreign key to the history table.
--
-- The task table holds finished tasks only, written once on completion (append-only, zero
-- completion dead tuples). Ephemeral topics (Retention.none()) never write to it at all. Because
-- queue has no foreign key to task and task holds no unfinished rows, task can optionally be
-- provisioned as PARTITION BY RANGE (completed_at) for O(1) time-based partition drops.
--
-- Functions, views and triggers live in the repeatable R__ files.
-- Plain SQL, applied by the library's runner, Flyway, Liquibase or a DBA pipeline alike.

CREATE SCHEMA IF NOT EXISTS ${pgtasks_schema};

-- scheduled:   delayed (push delay or later()); doesn't hold back later tasks under SINGULAR.
-- retrying:    backing off after a failure; holds its place in line.
-- dead_letter: out of attempts; waits for an operator to revive or discard it.
CREATE TYPE ${pgtasks_schema}.queue_state AS ENUM ('scheduled', 'retrying', 'ready', 'active', 'suspended', 'dead_letter');
CREATE TYPE ${pgtasks_schema}.task_outcome AS ENUM ('succeeded', 'filtered', 'failed', 'redundant', 'cancelled');

-- One row: the schema version, and the oldest library schema version that can still run
-- against it. Lets old and new nodes share the schema during a rolling deploy.
CREATE TABLE ${pgtasks_schema}.meta (
    singleton        boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version          integer NOT NULL CHECK (version > 0),
    compatible_from  integer NOT NULL CHECK (compatible_from BETWEEN 1 AND version),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ${pgtasks_schema}.topic (
    id                    integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name                  text NOT NULL UNIQUE CHECK (length(name) BETWEEN 1 AND 200),
    -- How long finished tasks are kept per outcome, as ISO-8601 durations: {"succeeded": "P30D",
    -- "filtered": "PT0S"}. Outcomes absent from the object are kept forever. Set by the nodes
    -- that run the topic, so whichever node leads housekeeping applies it.
    retention             jsonb CHECK (jsonb_typeof(retention) = 'object'),
    -- How long idle identifier_state rows (keepLastOutput) are kept. NULL keeps them forever.
    -- Set by the nodes that run the topic, so whichever node leads housekeeping prunes them.
    last_output_retention interval CHECK (last_output_retention > interval '0'),
    paused_at             timestamptz,
    created_at            timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE ${pgtasks_schema}.node (
    id            integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name          text NOT NULL,
    version       text,
    started_at    timestamptz NOT NULL DEFAULT now(),
    heartbeat_at  timestamptz NOT NULL DEFAULT now(),
    -- How long the node may go without a heartbeat before the housekeeping leader requeues its
    -- tasks: its own setting, which it fences itself by, not the leader's. NULL: the leader's.
    expiry        interval CHECK (expiry > interval '0')
);
CREATE INDEX node_heartbeat_idx ON ${pgtasks_schema}.node (heartbeat_at);

CREATE SEQUENCE ${pgtasks_schema}.task_id_seq AS bigint;

-- Finished task history only, written once on completion/cancel/discard/supersede.
CREATE TABLE ${pgtasks_schema}.task (
    id                bigint PRIMARY KEY,
    topic_id          integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id),
    identifier        text NOT NULL,
    reference         text,
    payload           text,
    payload_type      text,
    parent_id         bigint,
    root_id           bigint,
    headers           jsonb,
    created_at        timestamptz NOT NULL,
    outcome           ${pgtasks_schema}.task_outcome NOT NULL,
    previous_outcome  ${pgtasks_schema}.task_outcome,
    output            text,
    error             jsonb,
    attempts          integer NOT NULL DEFAULT 0,
    completed_at      timestamptz NOT NULL
) WITH (
    autovacuum_vacuum_scale_factor = 0.01
);
-- History per identifier: REPLACE and finished search by identifier.
CREATE INDEX task_identifier_idx ON ${pgtasks_schema}.task (topic_id, identifier, id);
-- Finished search by correlation reference within a topic.
CREATE INDEX task_reference_idx ON ${pgtasks_schema}.task (topic_id, reference, id) WHERE reference IS NOT NULL;
CREATE INDEX task_root_idx ON ${pgtasks_schema}.task (root_id, id) WHERE root_id IS NOT NULL;
-- Resolving a date to a task id; tiny, because created_at grows with id.
CREATE INDEX task_created_brin ON ${pgtasks_schema}.task USING brin (created_at);
-- Finished-task browsing per topic (newest or oldest first) with keyset paging and partition pruning.
CREATE INDEX task_topic_completed_idx ON ${pgtasks_schema}.task (topic_id, completed_at DESC, id DESC);
-- Results by outcome/period and retention: one outcome's rows ordered for both purge and finished search.
CREATE INDEX task_completed_idx ON ${pgtasks_schema}.task (topic_id, outcome, completed_at DESC, id DESC);

-- Long-term archive for finished tasks evacuated before a partitioned history drop. Stays empty
-- when history is unpartitioned so every node, migration tool and task_view shares one schema.
CREATE TABLE ${pgtasks_schema}.task_archive (
    id                bigint PRIMARY KEY,
    topic_id          integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id),
    identifier        text NOT NULL,
    reference         text,
    payload           text,
    payload_type      text,
    parent_id         bigint,
    root_id           bigint,
    headers           jsonb,
    created_at        timestamptz NOT NULL,
    outcome           ${pgtasks_schema}.task_outcome NOT NULL,
    previous_outcome  ${pgtasks_schema}.task_outcome,
    output            text,
    error             jsonb,
    attempts          integer NOT NULL DEFAULT 0,
    completed_at      timestamptz NOT NULL
);
CREATE INDEX task_archive_identifier_idx ON ${pgtasks_schema}.task_archive (topic_id, identifier, id);
CREATE INDEX task_archive_reference_idx ON ${pgtasks_schema}.task_archive (topic_id, reference, id) WHERE reference IS NOT NULL;
CREATE INDEX task_archive_root_idx ON ${pgtasks_schema}.task_archive (root_id, id) WHERE root_id IS NOT NULL;
CREATE INDEX task_archive_topic_completed_idx ON ${pgtasks_schema}.task_archive (topic_id, completed_at DESC, id DESC);
CREATE INDEX task_archive_completed_idx ON ${pgtasks_schema}.task_archive (topic_id, outcome, completed_at DESC, id DESC);

-- Hot, self-contained table for unfinished tasks.
CREATE TABLE ${pgtasks_schema}.queue (
    task_id          bigint PRIMARY KEY DEFAULT nextval('${pgtasks_schema}.task_id_seq'),
    topic_id         integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id),
    identifier       text NOT NULL,
    state            ${pgtasks_schema}.queue_state NOT NULL,
    priority         integer NOT NULL DEFAULT 0,
    run_at           timestamptz,
    attempt          integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    node_id          integer REFERENCES ${pgtasks_schema}.node (id),
    claimed_at       timestamptz,
    dedup_key        text,
    -- Failed runs in a row, counted or not: the backoff grows with them, so an outage that
    -- doesn't use up attempts still backs off. first_failed_at is when the first of them failed.
    failures         integer NOT NULL DEFAULT 0,
    first_failed_at  timestamptz,
    -- Times the task's node died under it: requeued with a backoff, dead-lettered at the third.
    expiries         integer NOT NULL DEFAULT 0,
    reference        text,
    payload          text,
    payload_type     text,
    parent_id        bigint,
    root_id          bigint,
    headers          jsonb,
    error            jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    CHECK ((state = 'active') = (node_id IS NOT NULL)),
    CHECK ((state IN ('scheduled', 'retrying')) = (run_at IS NOT NULL))
) WITH (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 500,
    autovacuum_analyze_scale_factor = 0.02,
    autovacuum_analyze_threshold = 500
);
-- Polling: holds only ready rows, so it stays tiny.
CREATE INDEX queue_ready_idx ON ${pgtasks_schema}.queue (topic_id, priority DESC, task_id) WHERE state = 'ready';
-- Per-identifier ordering, SUPERSEDE, REPLACE and COALESCE.
CREATE INDEX queue_identifier_idx ON ${pgtasks_schema}.queue (topic_id, identifier, task_id);
-- Promoting due retries and delayed tasks.
CREATE INDEX queue_due_idx ON ${pgtasks_schema}.queue (run_at) WHERE state IN ('scheduled', 'retrying');
-- Requeueing tasks from dead nodes.
CREATE INDEX queue_active_idx ON ${pgtasks_schema}.queue (node_id) WHERE state = 'active';
-- How many tasks are failing, and since when, for the count snapshots: few next to the backlog.
CREATE INDEX queue_failing_idx ON ${pgtasks_schema}.queue (topic_id, first_failed_at) WHERE failures > 0;
-- Listing, reviving and discarding a topic's dead letters, which are few next to its backlog.
CREATE INDEX queue_dead_letter_idx ON ${pgtasks_schema}.queue (topic_id, task_id) WHERE state = 'dead_letter';
-- Operator lookup by correlation reference among unfinished tasks. Partial so it never competes
-- with queue_identifier_idx in claims when queue statistics say empty.
CREATE INDEX queue_reference_idx ON ${pgtasks_schema}.queue (topic_id, reference) WHERE reference IS NOT NULL;
-- Workflow lineage lookup among unfinished tasks.
CREATE INDEX queue_root_idx ON ${pgtasks_schema}.queue (root_id, task_id) WHERE root_id IS NOT NULL;
-- Idempotent push: at most one unfinished task per key. Finished tasks leave the queue. Partial,
-- because most tasks have no key, and because a full index led by topic_id would compete with
-- queue_identifier_idx in claims whenever the queue's statistics say it is empty.
CREATE UNIQUE INDEX queue_dedup_idx ON ${pgtasks_schema}.queue (topic_id, dedup_key) WHERE dedup_key IS NOT NULL;

-- Per-identifier last output carry-over for topics with keepLastOutput enabled.
CREATE TABLE ${pgtasks_schema}.identifier_state (
    topic_id     integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id) ON DELETE CASCADE,
    identifier   text NOT NULL,
    last_output  text,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic_id, identifier)
);
CREATE INDEX identifier_state_updated_idx ON ${pgtasks_schema}.identifier_state (topic_id, updated_at);

-- Queue counts per topic, snapshotted by the housekeeping leader, so dashboards and health
-- checks don't count live.
CREATE TABLE ${pgtasks_schema}.topic_count (
    topic_id         integer PRIMARY KEY REFERENCES ${pgtasks_schema}.topic (id),
    taken_at         timestamptz NOT NULL,
    scheduled        bigint NOT NULL,
    retrying         bigint NOT NULL,
    ready            bigint NOT NULL,
    active           bigint NOT NULL,
    suspended        bigint NOT NULL,
    dead_letters     bigint NOT NULL,
    due              bigint NOT NULL,
    next_run_at      timestamptz,
    -- When the oldest ready task was pushed: how long the topic's work has been waiting.
    oldest_ready_at  timestamptz,
    -- Unfinished tasks whose last run failed, and when the longest-failing one first failed.
    failing            bigint NOT NULL DEFAULT 0,
    oldest_failing_at  timestamptz
);

-- Leases on cluster-wide jobs, such as housekeeping. A node holds a lease by renewing it within
-- its term, so a node that dies or hangs loses it once the term runs out, without closing
-- anything.
CREATE TABLE ${pgtasks_schema}.lease (
    name         text PRIMARY KEY,
    node_id      integer NOT NULL REFERENCES ${pgtasks_schema}.node (id) ON DELETE CASCADE,
    acquired_at  timestamptz NOT NULL,
    expires_at   timestamptz NOT NULL
);

-- One row per extension and key. The key's "C" collation orders keys by code point and lets a
-- prefix LIKE use the primary key's index. version starts at 1 and grows by one on each write,
-- for compare-and-set writes. expires_at is optional; housekeeping sweeps expired rows via the
-- partial index below.
CREATE TABLE ${pgtasks_schema}.extension_data (
    extension   text COLLATE "C" NOT NULL CHECK (length(extension) BETWEEN 1 AND 200),
    key         text COLLATE "C" NOT NULL CHECK (length(key) BETWEEN 1 AND 200),
    value       text NOT NULL,
    version     bigint NOT NULL CHECK (version > 0),
    updated_at  timestamptz NOT NULL,
    expires_at  timestamptz,
    PRIMARY KEY (extension, key)
);
CREATE INDEX extension_data_expires_idx ON ${pgtasks_schema}.extension_data (expires_at) WHERE expires_at IS NOT NULL;

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 1, 1)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
