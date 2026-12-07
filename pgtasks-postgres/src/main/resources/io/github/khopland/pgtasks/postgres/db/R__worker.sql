-- revision: 1
-- Workers in any language: claim tasks, then complete or fail each one, all in SQL.
--
--   SELECT pgtasks.register_worker('mailer-1', topics => ARRAY['invoice.send']);  -- once: id 7
--   SELECT * FROM pgtasks.claim(7, 'invoice.send', 10);            -- up to 10 tasks, now active
--   SELECT pgtasks.complete(7, task_id, claim);                    -- each one that succeeded
--   SELECT pgtasks.fail(7, task_id, claim, 'SMTP down', interval '30 seconds');  -- retried in 30 s
--   SELECT pgtasks.fail(7, task_id, claim, 'no such invoice');     -- a dead letter
--   SELECT pgtasks.heartbeat(7);                                   -- at least every expiry / 4
--   SELECT pgtasks.unregister_worker(7);                           -- at shutdown
--
-- A worker is a node, as a JVM node is: a row in the node table, which the dashboard lists, and
-- registering it registers the topics it runs, as a JVM node's start does, so producers can push
-- to them. It
-- stays alive by claiming or beating within its expiry; once it hasn't for that long, the next
-- claim of any worker in the topic, or a JVM node's housekeeping, gives its tasks to others, with
-- a backoff, and the third time a node dies under a task makes the task a dead letter.
--
-- complete and fail are fenced: each takes the claim number claim returned, and does nothing,
-- returning false, if the task was taken over since. A worker that gets false lost the task to
-- another and must not act on it further.
--
-- A claim takes the topic's ready tasks by priority, then push order, skipping tasks other claims
-- hold, and makes due delayed and retrying tasks ready first, so workers need no JVM node beside
-- them. It knows nothing of a JVM topic's settings: no SINGULAR ordering, no fairness groups or
-- caps. Give a topic either JVM handlers or SQL workers, not both.
--
-- SECURITY DEFINER with a fixed search_path, and revoked from PUBLIC: grant EXECUTE on them to the
-- roles that run workers. Repeatable: re-applied whenever this file changes.

CREATE OR REPLACE FUNCTION ${pgtasks_schema}.register_worker(name text, expiry interval DEFAULT interval '1 minute',
                                                             topics text[] DEFAULT NULL)
RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_id integer;
BEGIN
    IF register_worker.name IS NULL OR register_worker.name = '' THEN
        RAISE EXCEPTION 'a worker needs a name' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF register_worker.expiry IS NULL OR register_worker.expiry < interval '1 second' THEN
        RAISE EXCEPTION 'expiry must be at least a second, not %', register_worker.expiry USING ERRCODE = 'invalid_parameter_value';
    END IF;
    PERFORM ${pgtasks_schema}.create_topic(t) FROM unnest(register_worker.topics) AS t;
    INSERT INTO ${pgtasks_schema}.node AS n (name, version, expiry)
    VALUES (register_worker.name, 'sql', register_worker.expiry)
    RETURNING n.id INTO v_id;
    RETURN v_id;
END
$$;

-- False once the worker is gone: it was away so long that housekeeping deleted it. Register again.
CREATE OR REPLACE FUNCTION ${pgtasks_schema}.heartbeat(worker integer)
RETURNS boolean
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
    WITH beat AS (
        UPDATE ${pgtasks_schema}.node n SET heartbeat_at = now() WHERE n.id = heartbeat.worker RETURNING 1
    )
    SELECT EXISTS (SELECT FROM beat)
$$;

-- Gives the worker's running tasks back, ready at once and without counting the attempt, and
-- deletes the worker. Returns how many tasks it gave back.
CREATE OR REPLACE FUNCTION ${pgtasks_schema}.unregister_worker(worker integer)
RETURNS integer
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    v_released integer;
BEGIN
    UPDATE ${pgtasks_schema}.queue q
    SET state = 'ready', node_id = NULL, claimed_at = NULL, attempt = q.attempt - 1
    WHERE q.node_id = unregister_worker.worker AND q.state = 'active';
    GET DIAGNOSTICS v_released = ROW_COUNT;
    DELETE FROM ${pgtasks_schema}.node n WHERE n.id = unregister_worker.worker;
    RETURN v_released;
END
$$;

CREATE OR REPLACE FUNCTION ${pgtasks_schema}.claim(worker integer, topic text, max integer DEFAULT 1)
RETURNS TABLE (
    task_id       bigint,
    claim         integer,
    identifier    text,
    attempt       integer,
    payload       text,
    payload_type  text,
    reference     text,
    headers       jsonb,
    group_key     text,
    created_at    timestamptz
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    -- By position: claim.<argument> would read the result column claim.
    v_worker integer := $1;
    v_name   text := $2;
    v_max    integer := $3;
    v_topic  integer;
BEGIN
    IF v_max IS NULL OR v_max < 1 OR v_max > 10000 THEN
        RAISE EXCEPTION 'max must be between 1 and 10000, not %', v_max USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- Claiming is a sign of life.
    UPDATE ${pgtasks_schema}.node n SET heartbeat_at = now() WHERE n.id = v_worker;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'worker % is not registered, or was away so long that it was deleted; register again', v_worker
            USING ERRCODE = 'no_data_found';
    END IF;
    SELECT tp.id INTO v_topic FROM ${pgtasks_schema}.topic tp WHERE tp.name = v_name;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    -- Tasks of workers that stopped: as the JVM housekeeper requeues them (Housekeeper.EXPIRIES),
    -- 30 s backoff doubling with each expiry, a dead letter at the third.
    UPDATE ${pgtasks_schema}.queue q
    SET state = CASE WHEN q.expiries + 1 >= 3 THEN 'dead_letter' ELSE 'retrying' END::${pgtasks_schema}.queue_state,
        run_at = CASE WHEN q.expiries + 1 >= 3 THEN NULL
                      ELSE now() + interval '30 seconds' * power(2, least(q.expiries, 20)) END,
        node_id = NULL, claimed_at = NULL,
        expiries = q.expiries + 1,
        failures = q.failures + 1,
        first_failed_at = coalesce(q.first_failed_at, now()),
        error = jsonb_build_object('message', CASE WHEN q.expiries + 1 >= 3
                THEN 'Expired ' || (q.expiries + 1) || ' times: the node running it stopped every time'
                ELSE 'Expired: the node running it stopped' END, 'type', 'expired')
    WHERE q.ctid = ANY (ARRAY(
        SELECT o.ctid FROM ${pgtasks_schema}.queue o
        WHERE o.state = 'active'
          AND o.topic_id = v_topic
          AND o.node_id IN (SELECT n.id FROM ${pgtasks_schema}.node n
                            WHERE n.heartbeat_at < now() - coalesce(n.expiry, interval '1 minute'))
        FOR UPDATE OF o SKIP LOCKED));

    -- Due delayed and retrying tasks become ready, as the housekeeper's promotion makes them.
    UPDATE ${pgtasks_schema}.queue q
    SET state = 'ready', run_at = NULL
    WHERE q.ctid = ANY (ARRAY(
        SELECT o.ctid FROM ${pgtasks_schema}.queue o
        WHERE o.state IN ('scheduled', 'retrying')
          AND o.topic_id = v_topic
          AND o.run_at <= clock_timestamp()
          AND (o.expires_at IS NULL OR o.expires_at > clock_timestamp())
        ORDER BY o.run_at
        LIMIT 1000
        FOR UPDATE OF o SKIP LOCKED));

    RETURN QUERY
    WITH picked AS MATERIALIZED (
        SELECT c.ctid AS row
        FROM ${pgtasks_schema}.queue c
        WHERE c.topic_id = v_topic
          AND c.state = 'ready'
          AND (c.expires_at IS NULL OR c.expires_at > statement_timestamp())
          AND NOT EXISTS (SELECT FROM ${pgtasks_schema}.topic p WHERE p.id = v_topic AND p.paused_at IS NOT NULL)
        ORDER BY c.priority DESC, c.task_id
        LIMIT v_max
        FOR UPDATE OF c SKIP LOCKED
    ),
    claimed AS (
        UPDATE ${pgtasks_schema}.queue q
        SET state = 'active', node_id = v_worker, attempt = q.attempt + 1, claims = q.claims + 1,
            claimed_at = clock_timestamp(), expires_at = NULL
        WHERE q.ctid = ANY (ARRAY(SELECT row FROM picked))
        RETURNING q.task_id, q.claims, q.identifier, q.attempt, q.payload, q.payload_type, q.reference, q.headers,
                  q.group_key, q.created_at, q.priority
    )
    SELECT c.task_id, c.claims, c.identifier, c.attempt, c.payload, c.payload_type, c.reference, c.headers,
           c.group_key, c.created_at
    FROM claimed c
    ORDER BY c.priority DESC, c.task_id;
END
$$;

-- Finishes a claimed task as succeeded (or filtered: done, but nothing to do). False if the task
-- isn't this claim's any more.
CREATE OR REPLACE FUNCTION ${pgtasks_schema}.complete(worker integer, task_id bigint, claim integer,
                                                      output text DEFAULT NULL, outcome text DEFAULT 'succeeded')
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    v_outcome text := lower(complete.outcome);
    v_done    integer;
BEGIN
    IF v_outcome IS NULL OR v_outcome NOT IN ('succeeded', 'filtered') THEN
        RAISE EXCEPTION 'outcome is succeeded or filtered, not %', coalesce(complete.outcome, 'NULL')
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    WITH done AS (
        DELETE FROM ${pgtasks_schema}.queue q
        WHERE q.task_id = complete.task_id
          AND q.claims = complete.claim
          AND q.node_id = complete.worker
          AND q.state = 'active'
        RETURNING q.*
    ),
    kept AS (
        INSERT INTO ${pgtasks_schema}.task (
            id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
            headers, created_at, outcome, output, error, attempts, completed_at
        )
        SELECT d.task_id, d.topic_id, d.identifier, d.reference, d.payload, d.payload_type, d.parent_id, d.root_id, d.group_key,
               d.headers, d.created_at, v_outcome::${pgtasks_schema}.task_outcome, complete.output, d.error, d.attempt, now()
        FROM done d
        JOIN ${pgtasks_schema}.topic tp ON tp.id = d.topic_id
        WHERE coalesce(tp.retention ->> v_outcome, '') <> 'PT0S'
    )
    SELECT count(*) INTO v_done FROM done;
    RETURN v_done > 0;
END
$$;

-- Fails a claimed task: retried after retry_in (counting the attempt), or with no retry_in a dead
-- letter for an operator to revive or discard. False if the task isn't this claim's any more.
CREATE OR REPLACE FUNCTION ${pgtasks_schema}.fail(worker integer, task_id bigint, claim integer,
                                                  error text, retry_in interval DEFAULT NULL, error_type text DEFAULT NULL)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
BEGIN
    IF fail.retry_in < interval '0' OR fail.retry_in > interval '1000 years' THEN
        RAISE EXCEPTION 'retry_in must be between 0 and a thousand years, not %', fail.retry_in USING ERRCODE = 'invalid_parameter_value';
    END IF;
    UPDATE ${pgtasks_schema}.queue q
    SET state = CASE WHEN fail.retry_in IS NULL THEN 'dead_letter'
                     WHEN fail.retry_in = interval '0' THEN 'ready'
                     ELSE 'retrying' END::${pgtasks_schema}.queue_state,
        run_at = CASE WHEN fail.retry_in > interval '0' THEN now() + fail.retry_in END,
        node_id = NULL,
        claimed_at = NULL,
        failures = q.failures + 1,
        first_failed_at = coalesce(q.first_failed_at, now()),
        error = jsonb_strip_nulls(jsonb_build_object('message', left(coalesce(fail.error, 'failed'), 8000), 'type', fail.error_type))
    WHERE q.task_id = fail.task_id
      AND q.claims = fail.claim
      AND q.node_id = fail.worker
      AND q.state = 'active';
    RETURN FOUND;
END
$$;

REVOKE ALL ON FUNCTION ${pgtasks_schema}.register_worker(text, interval, text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ${pgtasks_schema}.heartbeat(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION ${pgtasks_schema}.unregister_worker(integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION ${pgtasks_schema}.claim(integer, text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION ${pgtasks_schema}.complete(integer, bigint, integer, text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ${pgtasks_schema}.fail(integer, bigint, integer, text, interval, text) FROM PUBLIC;
