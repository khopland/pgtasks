-- revision: 5
-- Unified view of unfinished tasks (queue), finished history (task) and archived history
-- (task_archive). Repeatable.
-- CREATE OR REPLACE VIEW can only add columns at the end; to drop or change one, drop the view
-- in the versioned file that needs it.

CREATE OR REPLACE VIEW ${pgtasks_schema}.task_view AS
SELECT tp.name AS topic,
       q.task_id AS id,
       q.identifier,
       q.state::text AS state,
       q.attempt,
       q.run_at,
       q.priority,
       n.name AS node,
       q.claimed_at,
       q.reference,
       q.parent_id,
       q.root_id,
       q.created_at,
       NULL::timestamptz AS completed_at,
       NULL::${pgtasks_schema}.task_outcome AS previous_outcome,
       q.payload_type,
       q.payload,
       NULL::text AS output,
       q.error,
       q.headers,
       q.expires_at,
       q.group_key,
       CASE WHEN q.state = 'active' THEN q.progress END AS progress,
       CASE WHEN q.state = 'active' THEN q.progress_message END AS progress_message,
       CASE WHEN q.state = 'active' THEN q.progress_at END AS progress_at,
       q.cancel_requested_at
FROM ${pgtasks_schema}.queue q
JOIN ${pgtasks_schema}.topic tp ON tp.id = q.topic_id
LEFT JOIN ${pgtasks_schema}.node n ON n.id = q.node_id
UNION ALL
SELECT tp.name AS topic,
       t.id,
       t.identifier,
       t.outcome::text AS state,
       t.attempts AS attempt,
       NULL::timestamptz AS run_at,
       NULL::integer AS priority,
       NULL::text AS node,
       NULL::timestamptz AS claimed_at,
       t.reference,
       t.parent_id,
       t.root_id,
       t.created_at,
       t.completed_at,
       t.previous_outcome,
       t.payload_type,
       t.payload,
       t.output,
       t.error,
       t.headers,
       NULL::timestamptz AS expires_at,
       t.group_key,
       NULL::double precision AS progress,
       NULL::text AS progress_message,
       NULL::timestamptz AS progress_at,
       NULL::timestamptz AS cancel_requested_at
FROM ${pgtasks_schema}.task t
JOIN ${pgtasks_schema}.topic tp ON tp.id = t.topic_id
UNION ALL
SELECT tp.name AS topic,
       a.id,
       a.identifier,
       a.outcome::text AS state,
       a.attempts AS attempt,
       NULL::timestamptz AS run_at,
       NULL::integer AS priority,
       NULL::text AS node,
       NULL::timestamptz AS claimed_at,
       a.reference,
       a.parent_id,
       a.root_id,
       a.created_at,
       a.completed_at,
       a.previous_outcome,
       a.payload_type,
       a.payload,
       a.output,
       a.error,
       a.headers,
       NULL::timestamptz AS expires_at,
       a.group_key,
       NULL::double precision AS progress,
       NULL::text AS progress_message,
       NULL::timestamptz AS progress_at,
       NULL::timestamptz AS cancel_requested_at
FROM ${pgtasks_schema}.task_archive a
JOIN ${pgtasks_schema}.topic tp ON tp.id = a.topic_id;
