-- Fairness groups: an optional group on each task, such as a tenant. A claim takes round-robin
-- from the groups that have ready tasks, so one group's backlog never holds back the others, and
-- can cap how many tasks of one group are active at once.
--
-- Not compatible with schema 3 nodes: they would claim grouped tasks in plain priority order,
-- ignoring the caps, and lose a task's group when it finishes. Stop them before applying this.

-- The "C" collation orders groups by code point, as the in-memory store does, and makes the
-- comparisons a claim's walk over the groups does cheap.
ALTER TABLE ${pgtasks_schema}.queue
    ADD COLUMN group_key text COLLATE "C";
ALTER TABLE ${pgtasks_schema}.task
    ADD COLUMN group_key text COLLATE "C";
ALTER TABLE ${pgtasks_schema}.task_archive
    ADD COLUMN group_key text COLLATE "C";

-- Each ready task sits in exactly one of the two ready indexes, so a task costs the indexes what
-- it did before, and a topic without groups claims from queue_ready_idx alone, as before.
-- Ungrouped ready tasks, by priority: a plain claim, and a fair claim's shared group.
DROP INDEX ${pgtasks_schema}.queue_ready_idx;
CREATE INDEX queue_ready_idx ON ${pgtasks_schema}.queue (topic_id, priority DESC, task_id)
    WHERE state = 'ready' AND group_key IS NULL;
-- Grouped ready tasks: a fair claim walks the groups (one descent each) and takes each group's
-- head of line by priority.
CREATE INDEX queue_group_ready_idx ON ${pgtasks_schema}.queue (topic_id, group_key, priority DESC, task_id)
    WHERE state = 'ready' AND group_key IS NOT NULL;
-- A group's active tasks, counted up to its cap. Active tasks are few next to the backlog.
CREATE INDEX queue_group_active_idx ON ${pgtasks_schema}.queue (topic_id, group_key)
    WHERE state = 'active' AND group_key IS NOT NULL;

-- Finished search by group (one tenant's history), newest or oldest first. Partial, so tasks
-- without a group cost history nothing more.
CREATE INDEX task_group_idx ON ${pgtasks_schema}.task (topic_id, group_key, completed_at DESC, id DESC)
    WHERE group_key IS NOT NULL;
CREATE INDEX task_archive_group_idx ON ${pgtasks_schema}.task_archive (topic_id, group_key, completed_at DESC, id DESC)
    WHERE group_key IS NOT NULL;

INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 4, 4)
ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
