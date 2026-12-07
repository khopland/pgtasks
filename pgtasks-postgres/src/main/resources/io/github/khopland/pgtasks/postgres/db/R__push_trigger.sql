-- revision: 1
-- Turns writes to a table into tasks, in the same commit, with no application code:
--
--   SELECT pgtasks.create_trigger('orders', 'order.created');
--   SELECT pgtasks.create_trigger('orders', 'order.paid', events => ARRAY['UPDATE'],
--                                 condition => 'OLD.status <> ''paid'' AND NEW.status = ''paid''');
--   SELECT pgtasks.drop_trigger('orders', 'order.paid');
--
-- Each row written becomes one task on the topic, through pgtasks.push: its identifier is the
-- row's identifier column (the primary key unless named), its payload the row as a JSON object
-- (the old row for a delete), with payload type "json", so a Jackson codec reads it as a record of
-- the table's columns. The headers pgtasks-table and pgtasks-operation say where it came from.
--
-- create_trigger registers the topic and makes or replaces one row-level AFTER trigger per table
-- and topic, named after the topic, so calling it again changes it. It runs with the caller's
-- rights, since making a trigger takes owning the table, and with the caller's search_path, which
-- reads the condition. The trigger pushes with the rights of whoever writes the row, so those roles
-- need EXECUTE on pgtasks.push. Repeatable: re-applied whenever this file changes.

CREATE OR REPLACE FUNCTION ${pgtasks_schema}.push_row()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_row        jsonb;
    v_identifier text;
BEGIN
    IF TG_OP = 'DELETE' THEN
        v_row := to_jsonb(OLD);
    ELSE
        v_row := to_jsonb(NEW);
    END IF;
    v_identifier := v_row ->> TG_ARGV[1];
    IF v_identifier IS NULL THEN
        RAISE EXCEPTION 'pgtasks trigger % on %.%: column % is null, and a task needs an identifier',
            TG_NAME, TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_ARGV[1]
            USING ERRCODE = 'null_value_not_allowed';
    END IF;
    PERFORM ${pgtasks_schema}.push(
        topic => TG_ARGV[0],
        identifier => v_identifier,
        payload => v_row::text,
        insertion => TG_ARGV[2],
        headers => jsonb_build_object('pgtasks-table', format('%I.%I', TG_TABLE_SCHEMA, TG_TABLE_NAME), 'pgtasks-operation', TG_OP),
        payload_type => 'json');
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION ${pgtasks_schema}.create_trigger(
    table_name  regclass,
    topic       text,
    identifier  text DEFAULT NULL,
    events      text[] DEFAULT ARRAY['INSERT'],
    insertion   text DEFAULT 'append',
    condition   text DEFAULT NULL
)
RETURNS text
LANGUAGE plpgsql
AS $$
DECLARE
    v_identifier text := create_trigger.identifier;
    v_events     text[];
    v_name       text;
BEGIN
    IF create_trigger.table_name IS NULL OR create_trigger.topic IS NULL OR length(create_trigger.topic) NOT BETWEEN 1 AND 200 THEN
        RAISE EXCEPTION 'pgtasks.create_trigger takes a table and a topic of 1 to 200 characters' USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF create_trigger.insertion IS NULL OR lower(create_trigger.insertion) <> ALL (ARRAY['append', 'supersede', 'replace', 'coalesce']) THEN
        RAISE EXCEPTION 'insertion is append, supersede, replace or coalesce, not %', coalesce(create_trigger.insertion, 'NULL')
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    SELECT array_agg(DISTINCT upper(e) ORDER BY upper(e)) INTO v_events FROM unnest(create_trigger.events) AS e;
    IF v_events IS NULL OR NOT v_events <@ ARRAY['DELETE', 'INSERT', 'UPDATE'] THEN
        RAISE EXCEPTION 'events are one or more of INSERT, UPDATE and DELETE, not %', create_trigger.events
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    IF v_identifier IS NULL THEN
        SELECT CASE WHEN count(*) = 1 THEN min(a.attname) END INTO v_identifier
        FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
        WHERE i.indrelid = create_trigger.table_name AND i.indisprimary;
        IF v_identifier IS NULL THEN
            RAISE EXCEPTION '% has no single-column primary key; name the column that identifies a row with identifier => ''column''',
                create_trigger.table_name USING ERRCODE = 'invalid_parameter_value';
        END IF;
    ELSIF NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a
                      WHERE a.attrelid = create_trigger.table_name AND a.attname = v_identifier
                        AND a.attnum > 0 AND NOT a.attisdropped) THEN
        RAISE EXCEPTION '% has no column %', create_trigger.table_name, v_identifier USING ERRCODE = 'undefined_column';
    END IF;

    PERFORM ${pgtasks_schema}.create_topic(create_trigger.topic);
    v_name := ${pgtasks_schema}.trigger_name(create_trigger.topic);
    EXECUTE format('CREATE OR REPLACE TRIGGER %I AFTER %s ON %s FOR EACH ROW %s EXECUTE FUNCTION %I.push_row(%L, %L, %L)',
        v_name, array_to_string(v_events, ' OR '), create_trigger.table_name,
        CASE WHEN create_trigger.condition IS NULL THEN '' ELSE 'WHEN (' || create_trigger.condition || ')' END,
        '${pgtasks_schema}', create_trigger.topic, v_identifier, lower(create_trigger.insertion));
    RETURN v_name;
END
$$;

CREATE OR REPLACE FUNCTION ${pgtasks_schema}.drop_trigger(table_name regclass, topic text)
RETURNS void
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    EXECUTE format('DROP TRIGGER IF EXISTS %I ON %s', ${pgtasks_schema}.trigger_name(drop_trigger.topic), drop_trigger.table_name);
END
$$;

-- The trigger's name for a topic: <schema>_<topic>, or, when that is over the 63 bytes of a name,
-- its first 50 bytes and a hash of the topic. The schema's name keeps two schemas' triggers apart.
CREATE OR REPLACE FUNCTION ${pgtasks_schema}.trigger_name(topic text)
RETURNS text
LANGUAGE plpgsql
IMMUTABLE
SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    v_name text := '${pgtasks_schema}_' || trigger_name.topic;
BEGIN
    IF octet_length(v_name) <= 63 THEN
        RETURN v_name;
    END IF;
    v_name := left(v_name, 50);
    WHILE octet_length(v_name) > 50 LOOP
        v_name := left(v_name, -1);
    END LOOP;
    RETURN v_name || '_' || left(md5(trigger_name.topic), 12);
END
$$;

REVOKE ALL ON FUNCTION ${pgtasks_schema}.create_trigger(regclass, text, text, text[], text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ${pgtasks_schema}.drop_trigger(regclass, text) FROM PUBLIC;
