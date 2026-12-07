-- revision: 1
-- Pushes a task from SQL: from any language's driver, psql, pg_cron or a trigger. The task is
-- written in the caller's transaction, so it commits or rolls back with the caller's own writes,
-- and it is the same row a JVM producer writes: any node with a handler for the topic runs it.
--
--   SELECT pgtasks.push('invoice.send', 'invoice-42', '{"invoice": 42}');
--   SELECT pgtasks.push('invoice.send', 'invoice-42', '{"invoice": 42}',
--                       insertion => 'supersede', delay => interval '5 minutes');
--
-- The arguments are those of a Java Creation and push: insertion is append (the default),
-- supersede, replace or coalesce, as Insertion describes them; delay, run_at and suspended
-- exclude each other, as do ttl and expires_at. The payload is stored as given, so it must be what
-- the topic's codec decodes: JSON for a Jackson codec. headers is a JSON object of strings.
--
-- Returns the task's id: the new task's, or for coalesce the waiting task that took the payload.
-- NULL when the dedup key belongs to an unfinished task already (Pushed.Status.DUPLICATE).
--
-- Refuses a topic no node or create_topic has registered, as a JVM push does, so a misspelt topic
-- fails instead of queueing tasks nobody runs. Non-append insertions take the same advisory locks as
-- the Java store, so they serialize with JVM producers of the same identifiers. Push hooks of the
-- engine's extensions, such as fan-in or a quota, don't run: they live in the JVM.
--
-- SECURITY DEFINER with a fixed search_path: a caller needs EXECUTE on this function (and USAGE on
-- the schema), not rights on the tables. EXECUTE is revoked from PUBLIC; grant it to the roles
-- that push. Repeatable: re-applied whenever this file changes.

CREATE OR REPLACE FUNCTION ${pgtasks_schema}.push(
    topic        text,
    identifier   text,
    payload      text DEFAULT NULL,
    insertion    text DEFAULT 'append',
    delay        interval DEFAULT NULL,
    run_at       timestamptz DEFAULT NULL,
    suspended    boolean DEFAULT false,
    priority     integer DEFAULT 0,
    dedup_key    text DEFAULT NULL,
    reference    text DEFAULT NULL,
    headers      jsonb DEFAULT NULL,
    group_key    text DEFAULT NULL,
    ttl          interval DEFAULT NULL,
    expires_at   timestamptz DEFAULT NULL,
    payload_type text DEFAULT NULL
)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
-- Unqualified names are columns; the arguments are always written push.<name>.
#variable_conflict use_column
DECLARE
    v_insertion text := lower(push.insertion);
    v_topic     integer;
    v_headers   jsonb;
    v_now       timestamptz := statement_timestamp();
    v_due       timestamptz;
    v_state     ${pgtasks_schema}.queue_state;
    v_run_at    timestamptz;
    v_expires   timestamptz;
    v_id        bigint;
    v_keep      boolean;
BEGIN
    -- The checks of Creation, so a task pushed here is one a JVM producer could have pushed.
    IF push.topic IS NULL OR push.identifier IS NULL THEN
        RAISE EXCEPTION 'pgtasks.push takes a topic and an identifier' USING ERRCODE = 'null_value_not_allowed';
    END IF;
    IF push.identifier = '' THEN
        RAISE EXCEPTION 'identifier must not be empty' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF push.group_key = '' THEN
        RAISE EXCEPTION 'group_key must not be empty' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF octet_length(push.identifier) > 2048 OR octet_length(push.reference) > 2048
       OR octet_length(push.dedup_key) > 2048 OR octet_length(push.group_key) > 2048 THEN
        RAISE EXCEPTION 'identifier, reference, dedup_key and group_key take at most 2048 bytes each; the store indexes them'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF v_insertion IS NULL OR v_insertion NOT IN ('append', 'supersede', 'replace', 'coalesce') THEN
        RAISE EXCEPTION 'insertion is append, supersede, replace or coalesce, not %', coalesce(push.insertion, 'NULL')
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF (push.delay IS NOT NULL)::integer + (push.run_at IS NOT NULL)::integer + coalesce(push.suspended, false)::integer > 1 THEN
        RAISE EXCEPTION 'a task is either delayed, due at a time or suspended' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF push.delay < interval '0' OR push.delay > interval '1000 years' THEN
        RAISE EXCEPTION 'delay must be between 0 and a thousand years, not %', push.delay USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF push.ttl IS NOT NULL AND push.expires_at IS NOT NULL THEN
        RAISE EXCEPTION 'a task takes either a ttl or an expires_at, not both' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF push.ttl <= interval '0' OR push.ttl > interval '1000 years' THEN
        RAISE EXCEPTION 'ttl must be positive and at most a thousand years, not %', push.ttl USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF push.headers IS NOT NULL THEN
        IF jsonb_typeof(push.headers) <> 'object' THEN
            RAISE EXCEPTION 'headers must be a JSON object of strings, not %', push.headers USING ERRCODE = 'invalid_parameter_value';
        END IF;
        IF EXISTS (SELECT FROM jsonb_each(push.headers) AS h WHERE jsonb_typeof(h.value) NOT IN ('string', 'number', 'boolean')) THEN
            RAISE EXCEPTION 'headers must be a JSON object of strings, not %', push.headers USING ERRCODE = 'invalid_parameter_value';
        END IF;
        -- Stored as strings, as the JVM writes them; an empty object is no headers.
        SELECT jsonb_object_agg(h.key, h.value #>> '{}') INTO v_headers FROM jsonb_each(push.headers) AS h;
    END IF;

    SELECT tp.id INTO v_topic FROM ${pgtasks_schema}.topic tp WHERE tp.name = push.topic;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Unknown topic ''%''. Topics are created when the engine that processes them starts, or explicitly with %.create_topic(); a push never creates one.',
            push.topic, '${pgtasks_schema}' USING ERRCODE = 'undefined_object';
    END IF;

    IF coalesce(push.suspended, false) THEN
        v_state := 'suspended';
    ELSE
        v_due := coalesce(push.run_at, v_now + push.delay);
        IF v_due > v_now THEN
            v_state := 'scheduled';
            v_run_at := v_due;
        ELSE
            v_state := 'ready';
        END IF;
    END IF;
    v_expires := coalesce(push.expires_at, v_now + push.ttl);

    IF v_insertion <> 'append' THEN
        -- The locks of PostgresTaskStore.acquireIdentifierLocks: its topic lock shared, then the identifier's.
        PERFORM pg_advisory_xact_lock_shared(-1886745448, v_topic);
        PERFORM pg_advisory_xact_lock(hashtextextended(push.identifier, v_topic::bigint));
    END IF;

    IF v_insertion = 'coalesce' THEN
        -- The latest task still waiting for the identifier takes the new task's place.
        SELECT q.task_id INTO v_id
        FROM ${pgtasks_schema}.queue q
        WHERE q.topic_id = v_topic
          AND q.identifier = push.identifier
          AND q.state IN ('ready', 'scheduled', 'retrying')
          AND (q.expires_at IS NULL OR q.expires_at > clock_timestamp())
        ORDER BY q.task_id DESC
        LIMIT 1
        FOR UPDATE OF q;
        IF FOUND THEN
            UPDATE ${pgtasks_schema}.queue q
            SET state = v_state,
                run_at = v_run_at,
                priority = coalesce(push.priority, 0),
                failures = 0,
                first_failed_at = NULL,
                payload = push.payload,
                payload_type = push.payload_type,
                reference = push.reference,
                headers = v_headers,
                group_key = push.group_key,
                expires_at = v_expires
            WHERE q.task_id = v_id;
            RETURN v_id;
        END IF;
    END IF;

    INSERT INTO ${pgtasks_schema}.queue AS q (
        topic_id, identifier, state, priority, run_at, dedup_key,
        reference, payload, payload_type, headers, created_at, expires_at, group_key
    )
    VALUES (
        v_topic, push.identifier, v_state, coalesce(push.priority, 0), v_run_at, push.dedup_key,
        push.reference, push.payload, push.payload_type, v_headers, v_now, v_expires, push.group_key
    )
    ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
    RETURNING q.task_id INTO v_id;

    IF v_id IS NULL OR v_insertion NOT IN ('supersede', 'replace') THEN
        RETURN v_id;
    END IF;

    -- Earlier tasks for the identifier become redundant: waiting ones for supersede, every one not
    -- running for replace. Rows a concurrent transaction holds are skipped, as in the Java store.
    SELECT coalesce(tp.retention->>'redundant', '') <> 'PT0S' INTO v_keep
    FROM ${pgtasks_schema}.topic tp WHERE tp.id = v_topic;

    WITH superseded AS (
        DELETE FROM ${pgtasks_schema}.queue q
        WHERE q.topic_id = v_topic
          AND q.identifier = push.identifier
          AND q.task_id = ANY (ARRAY(
            SELECT o.task_id FROM ${pgtasks_schema}.queue o
            WHERE o.topic_id = v_topic
              AND o.identifier = push.identifier
              AND o.task_id <> v_id
              AND CASE WHEN v_insertion = 'supersede' THEN o.state IN ('ready', 'scheduled', 'retrying')
                       ELSE o.state <> 'active' END
            FOR UPDATE OF o SKIP LOCKED))
        RETURNING q.*
    )
    INSERT INTO ${pgtasks_schema}.task (
        id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id, group_key,
        headers, created_at, outcome, error, attempts, completed_at
    )
    SELECT s.task_id, s.topic_id, s.identifier, s.reference, s.payload, s.payload_type, s.parent_id, s.root_id, s.group_key,
           s.headers, s.created_at, 'redundant', s.error, s.attempt, v_now
    FROM superseded s
    WHERE v_keep;

    IF v_insertion = 'replace' THEN
        UPDATE ${pgtasks_schema}.task t
        SET previous_outcome = t.outcome, outcome = 'redundant'
        WHERE t.id = ANY (ARRAY(
            SELECT d.id FROM ${pgtasks_schema}.task d
            WHERE d.topic_id = v_topic
              AND d.identifier = push.identifier
              AND d.outcome IN ('succeeded', 'filtered', 'failed')
            FOR UPDATE OF d SKIP LOCKED))
          AND t.topic_id = v_topic;
    END IF;

    RETURN v_id;
END
$$;

REVOKE ALL ON FUNCTION ${pgtasks_schema}.push(text, text, text, text, interval, timestamptz, boolean, integer, text, text, jsonb, text, interval, timestamptz, text) FROM PUBLIC;
