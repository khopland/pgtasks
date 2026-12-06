-- Durable workflows (pgtasks-flow): a row per run and its journal.
--
-- A run is keyed by its workflow and run key, the business id it was started with. Each
-- activation, one execution of the workflow's code on a node, raises `activation` first; every
-- checkpoint it writes afterwards matches on that number, so an activation that lost its claim
-- (a node paused past its expiry while another node took the run over) writes nothing more.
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
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL,
    finished_at      timestamptz,
    UNIQUE (workflow, run_key)
);

CREATE INDEX flow_run_status_idx ON ${pgtasks_schema}.flow_run (workflow, status, run_id DESC);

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
