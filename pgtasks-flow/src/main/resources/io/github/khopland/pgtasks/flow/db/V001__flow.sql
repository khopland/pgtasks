-- Durable workflows (pgtasks-flow): a row per run and its journal.
--
-- A run is keyed by its workflow and run key, the business id it was started with. Each
-- activation, one execution of the workflow's code on a node, raises `activation` first; every
-- checkpoint it writes afterwards matches on that number, so an activation that lost its claim
-- (a node paused past its expiry while another node took the run over) writes nothing more.
-- A waiting run says what for and when it wakes up next; a run asked to stop says why in
-- `cancel_requested`, and one started with a deadline is cancelled once it passes. A child run
-- points at its parent, which it signals when it finishes; `generation` counts the times the run
-- continued as new, its journal cleared and its input replaced.
CREATE TABLE ${pgtasks_schema}.flow_run (
    run_id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow         text COLLATE "C" NOT NULL,
    run_key          text COLLATE "C" NOT NULL,
    workflow_version integer NOT NULL,
    status           text NOT NULL,
    activation       bigint NOT NULL DEFAULT 0,
    input            text,
    input_type       text,
    output           text,
    error            text,
    journal_len      integer NOT NULL DEFAULT 0,
    waiting_for      text,
    wake_at          timestamptz,
    cancel_requested text,
    deadline_at      timestamptz,
    parent_run_id    bigint REFERENCES ${pgtasks_schema}.flow_run ON DELETE SET NULL,
    generation       integer NOT NULL DEFAULT 0,
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL,
    finished_at      timestamptz,
    UNIQUE (workflow, run_key)
);

CREATE INDEX flow_run_status_idx ON ${pgtasks_schema}.flow_run (workflow, status, run_id DESC);
CREATE INDEX flow_run_finished_idx ON ${pgtasks_schema}.flow_run (workflow, finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX flow_run_parent_idx ON ${pgtasks_schema}.flow_run (parent_run_id) WHERE parent_run_id IS NOT NULL;

-- The journal: what each Flow call of a run returned or threw, in the order the code made them.
CREATE TABLE ${pgtasks_schema}.flow_event (
    run_id      bigint NOT NULL REFERENCES ${pgtasks_schema}.flow_run ON DELETE CASCADE,
    seq         text COLLATE "C" NOT NULL,
    ordinal     integer NOT NULL,
    kind        text NOT NULL,
    name        text,
    result      text,
    result_type text,
    error_type  text,
    error       text,
    attempts    integer NOT NULL,
    started_at  timestamptz,
    finished_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, seq)
);

-- Signals sent to runs, consumed oldest first by the run's awaits of their name. A signal with a
-- dedup key is kept once per run, so a webhook delivered twice signals once.
CREATE TABLE ${pgtasks_schema}.flow_signal (
    signal_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       bigint NOT NULL REFERENCES ${pgtasks_schema}.flow_run ON DELETE CASCADE,
    name         text COLLATE "C" NOT NULL,
    payload      text,
    payload_type text,
    dedup_key    text COLLATE "C",
    consumed_seq text,
    sent_at      timestamptz NOT NULL,
    UNIQUE (run_id, dedup_key)
);

CREATE INDEX flow_signal_pending_idx ON ${pgtasks_schema}.flow_signal (run_id, name, signal_id) WHERE consumed_seq IS NULL;

-- Values a run published for queries (`Flow.publish`, `RunHandle.query`): the latest per key.
CREATE TABLE ${pgtasks_schema}.flow_state (
    run_id     bigint NOT NULL REFERENCES ${pgtasks_schema}.flow_run ON DELETE CASCADE,
    key        text COLLATE "C" NOT NULL,
    value      text NOT NULL,
    value_type text NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, key)
);
