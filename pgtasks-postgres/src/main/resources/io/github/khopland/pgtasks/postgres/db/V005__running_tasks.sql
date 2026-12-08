-- Long-running tasks: the progress a running task's handler reports, and an operator's request
-- that a running task stop.
--
-- Compatible with schema 4 nodes, so old and new nodes can run side by side during a rolling
-- deploy: an old node ignores both columns. It doesn't stop a task an operator asked to stop (the
-- request waits for a new node to claim the task), and a claim it makes keeps the progress an
-- earlier claim reported, though only until the task leaves the active state.

-- How far the running task has got, as its node last wrote: written at most about once a second
-- per node, for every task it runs at once, and cleared by the next claim. Shown only while the
-- task is active. An update that changes no indexed column, so it stays a HOT update.
ALTER TABLE ${pgtasks_schema}.queue
    ADD COLUMN progress double precision CHECK (progress BETWEEN 0 AND 1),
    ADD COLUMN progress_message text CHECK (length(progress_message) <= 1000),
    ADD COLUMN progress_at timestamptz,
    -- When an operator asked the running task to stop. Its node cancels its handler and finishes
    -- it as cancelled; if that run ends otherwise, by its node expiring or a retry, the next claim
    -- finishes it as cancelled without running it.
    ADD COLUMN cancel_requested_at timestamptz;

-- Each node looks for the requests against its running tasks on every heartbeat. Partial, so it
-- holds only the few tasks asked to stop.
CREATE INDEX queue_cancel_requested_idx ON ${pgtasks_schema}.queue (node_id) WHERE cancel_requested_at IS NOT NULL;

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 5, 4)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
