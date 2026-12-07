-- The rows pgtasks 0.4.0 left in every state (UpgradeSeed), for SchemaUpgradeTest.
-- Written by SchemaSnapshot; never edit it.

INSERT INTO ${pgtasks_schema}.topic OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.topic, $seed$[
{"id":1,"name":"upgrade","retention":{"succeeded": "P30D"},"last_output_retention":"2160:00:00","paused_at":null,"created_at":"2026-12-07T08:20:07.520933+00:00"}
]$seed$);

INSERT INTO ${pgtasks_schema}.node OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.node, $seed$[
{"id":1,"name":"old-node","version":"test","started_at":"2026-12-07T08:20:07.522892+00:00","heartbeat_at":"2026-12-07T08:20:07.522892+00:00","expiry":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.task OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.task, $seed$[
{"id":1,"topic_id":1,"identifier":"succeeded","reference":null,"payload":"payload-succeeded","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-07T08:20:07.539722+00:00","outcome":"succeeded","previous_outcome":null,"output":"v0","error":null,"attempts":1,"completed_at":"2026-12-07T08:20:07.547262+00:00","group_key":null},
{"id":2,"topic_id":1,"identifier":"filtered","reference":null,"payload":"payload-filtered","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-07T08:20:07.549427+00:00","outcome":"filtered","previous_outcome":null,"output":"not for us","error":null,"attempts":1,"completed_at":"2026-12-07T08:20:07.551654+00:00","group_key":null},
{"id":6,"topic_id":1,"identifier":"cancelled","reference":null,"payload":"payload-cancelled","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-07T08:20:07.569341+00:00","outcome":"cancelled","previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":"2026-12-07T08:20:07.57163+00:00","group_key":null},
{"id":8,"topic_id":1,"identifier":"superseding","reference":null,"payload":"payload-superseding","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-07T08:20:07.576273+00:00","outcome":"redundant","previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":"2026-12-07T08:20:07.578626+00:00","group_key":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.task_archive OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.task_archive, $seed$[
{"id":5,"topic_id":1,"identifier":"archived","reference":null,"payload":"payload-archived","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-07T08:20:07.559871+00:00","outcome":"succeeded","previous_outcome":null,"output":null,"error":null,"attempts":1,"completed_at":"2026-12-07T08:20:07.561706+00:00","group_key":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.queue OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.queue, $seed$[
{"task_id":10,"topic_id":1,"identifier":"ready","state":"ready","priority":0,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0,"reference":null,"payload":"payload-ready","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":null,"created_at":"2026-12-07T08:20:07.579469+00:00","expires_at":null,"claims":0,"group_key":null},
{"task_id":11,"topic_id":1,"identifier":"keyed","state":"ready","priority":5,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":"keyed-dedup","failures":0,"first_failed_at":null,"expiries":0,"reference":"ref-7","payload":"{\"order\":7}","payload_type":"com.example.Order","parent_id":null,"root_id":null,"headers":{"tenant": "north", "traceparent": "00-abc-def-01"},"error":null,"created_at":"2026-12-07T08:20:07.580357+00:00","expires_at":null,"claims":0,"group_key":null},
{"task_id":12,"topic_id":1,"identifier":"suspended","state":"suspended","priority":0,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0,"reference":null,"payload":null,"payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":null,"created_at":"2026-12-07T08:20:07.581013+00:00","expires_at":null,"claims":0,"group_key":null},
{"task_id":13,"topic_id":1,"identifier":"scheduled","state":"scheduled","priority":0,"run_at":"2126-11-13T08:20:07.581286+00:00","attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0,"reference":null,"payload":null,"payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":null,"created_at":"2026-12-07T08:20:07.581724+00:00","expires_at":null,"claims":0,"group_key":null},
{"task_id":3,"topic_id":1,"identifier":"dead","state":"dead_letter","priority":0,"run_at":null,"attempt":1,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":1,"first_failed_at":"2026-12-07T08:20:07.555497+00:00","expiries":0,"reference":null,"payload":"payload-dead","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":{"message": "gave up"},"created_at":"2026-12-07T08:20:07.553247+00:00","expires_at":null,"claims":1,"group_key":null},
{"task_id":4,"topic_id":1,"identifier":"retrying","state":"retrying","priority":0,"run_at":"2026-12-07T08:20:07.559724+00:00","attempt":1,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":1,"first_failed_at":"2026-12-07T08:20:07.558724+00:00","expiries":0,"reference":null,"payload":"payload-retrying","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":{"message": "boom"},"created_at":"2026-12-07T08:20:07.557062+00:00","expires_at":null,"claims":1,"group_key":null},
{"task_id":7,"topic_id":1,"identifier":"active","state":"active","priority":0,"run_at":null,"attempt":1,"node_id":1,"claimed_at":"2026-12-07T08:20:07.575388+00:00","dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0,"reference":null,"payload":"payload-active","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":null,"created_at":"2026-12-07T08:20:07.574332+00:00","expires_at":null,"claims":1,"group_key":null},
{"task_id":9,"topic_id":1,"identifier":"superseding","state":"ready","priority":0,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0,"reference":null,"payload":"payload-superseding","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"error":null,"created_at":"2026-12-07T08:20:07.578626+00:00","expires_at":null,"claims":0,"group_key":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.identifier_state OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.identifier_state, $seed$[
{"topic_id":1,"identifier":"succeeded","last_output":"v0","updated_at":"2026-12-07T08:20:07.547262+00:00"}
]$seed$);

INSERT INTO ${pgtasks_schema}.topic_count OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.topic_count, $seed$[
{"topic_id":1,"taken_at":"2026-12-07T08:20:07.58239+00:00","scheduled":1,"retrying":1,"ready":3,"active":1,"suspended":1,"dead_letters":1,"due":1,"next_run_at":"2026-12-07T08:20:07.559724+00:00","oldest_ready_at":"2026-12-07T08:20:07.578626+00:00","failing":2,"oldest_failing_at":"2026-12-07T08:20:07.555497+00:00"}
]$seed$);

INSERT INTO ${pgtasks_schema}.lease OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.lease, $seed$[
{"name":"housekeeping","node_id":1,"acquired_at":"2026-12-07T08:20:07.58239+00:00","expires_at":"2026-12-07T08:20:37.58239+00:00"}
]$seed$);

INSERT INTO ${pgtasks_schema}.extension_data OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.extension_data, $seed$[
{"extension":"seed","key":"expiring","value":"v1","version":2,"updated_at":"2026-12-07T08:20:07.58239+00:00","expires_at":"2126-11-13T08:20:07.58239+00:00"},
{"extension":"seed","key":"permanent","value":"v1","version":1,"updated_at":"2026-12-07T08:20:07.58239+00:00","expires_at":null}
]$seed$);

SELECT setval(pg_get_serial_sequence('${pgtasks_schema}.topic', 'id'), coalesce(max(id), 0) + 1, false) FROM ${pgtasks_schema}.topic;
SELECT setval(pg_get_serial_sequence('${pgtasks_schema}.node', 'id'), coalesce(max(id), 0) + 1, false) FROM ${pgtasks_schema}.node;
SELECT setval('${pgtasks_schema}.task_id_seq', greatest(
    coalesce((SELECT max(id) FROM ${pgtasks_schema}.task), 0),
    coalesce((SELECT max(id) FROM ${pgtasks_schema}.task_archive), 0),
    coalesce((SELECT max(task_id) FROM ${pgtasks_schema}.queue), 0)) + 1, false);
