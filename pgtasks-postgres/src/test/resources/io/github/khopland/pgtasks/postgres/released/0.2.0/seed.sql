-- The rows pgtasks 0.2.0 left in every state (UpgradeSeed), for SchemaUpgradeTest.
-- Written by SchemaSnapshot; never edit it.

INSERT INTO ${pgtasks_schema}.topic OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.topic, $seed$[
{"id":1,"name":"upgrade","retention":{"succeeded": "P30D"},"created_at":"2026-12-04T19:54:53.888389+00:00","paused_at":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.node OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.node, $seed$[
{"id":1,"name":"old-node","version":"test","started_at":"2026-12-04T19:54:53.890339+00:00","heartbeat_at":"2026-12-04T19:54:53.890339+00:00","expiry":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.task OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.task, $seed$[
{"id":1,"topic_id":1,"identifier":"succeeded","reference":null,"payload":"payload-succeeded","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.902953+00:00","outcome":"succeeded","previous_outcome":null,"output":null,"error":null,"attempts":1,"completed_at":"2026-12-04T19:54:53.910471+00:00"},
{"id":10,"topic_id":1,"identifier":"suspended","reference":null,"payload":null,"payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.934523+00:00","outcome":null,"previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":null},
{"id":11,"topic_id":1,"identifier":"scheduled","reference":null,"payload":null,"payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.935705+00:00","outcome":null,"previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":null},
{"id":2,"topic_id":1,"identifier":"filtered","reference":null,"payload":"payload-filtered","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.912194+00:00","outcome":"filtered","previous_outcome":null,"output":"not for us","error":null,"attempts":1,"completed_at":"2026-12-04T19:54:53.914619+00:00"},
{"id":3,"topic_id":1,"identifier":"dead","reference":null,"payload":"payload-dead","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.91641+00:00","outcome":null,"previous_outcome":null,"output":null,"error":{"message": "gave up"},"attempts":1,"completed_at":null},
{"id":4,"topic_id":1,"identifier":"retrying","reference":null,"payload":"payload-retrying","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.92125+00:00","outcome":null,"previous_outcome":null,"output":null,"error":{"message": "boom"},"attempts":1,"completed_at":null},
{"id":5,"topic_id":1,"identifier":"active","reference":null,"payload":"payload-active","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.925561+00:00","outcome":null,"previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":null},
{"id":6,"topic_id":1,"identifier":"superseding","reference":null,"payload":"payload-superseding","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.92797+00:00","outcome":"redundant","previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":"2026-12-04T19:54:53.930705+00:00"},
{"id":7,"topic_id":1,"identifier":"superseding","reference":null,"payload":"payload-superseding","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.930705+00:00","outcome":null,"previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":null},
{"id":8,"topic_id":1,"identifier":"ready","reference":null,"payload":"payload-ready","payload_type":null,"parent_id":null,"root_id":null,"headers":null,"created_at":"2026-12-04T19:54:53.931993+00:00","outcome":null,"previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":null},
{"id":9,"topic_id":1,"identifier":"keyed","reference":"ref-7","payload":"{\"order\":7}","payload_type":"com.example.Order","parent_id":null,"root_id":null,"headers":{"tenant": "north", "traceparent": "00-abc-def-01"},"created_at":"2026-12-04T19:54:53.933587+00:00","outcome":null,"previous_outcome":null,"output":null,"error":null,"attempts":0,"completed_at":null}
]$seed$);

INSERT INTO ${pgtasks_schema}.queue OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.queue, $seed$[
{"task_id":10,"topic_id":1,"identifier":"suspended","state":"suspended","priority":0,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0},
{"task_id":11,"topic_id":1,"identifier":"scheduled","state":"scheduled","priority":0,"run_at":"2126-11-10T19:54:53.934977+00:00","attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0},
{"task_id":3,"topic_id":1,"identifier":"dead","state":"dead_letter","priority":0,"run_at":null,"attempt":1,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":1,"first_failed_at":"2026-12-04T19:54:53.919176+00:00","expiries":0},
{"task_id":4,"topic_id":1,"identifier":"retrying","state":"retrying","priority":0,"run_at":"2026-12-04T19:54:53.92456+00:00","attempt":1,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":1,"first_failed_at":"2026-12-04T19:54:53.92356+00:00","expiries":0},
{"task_id":5,"topic_id":1,"identifier":"active","state":"active","priority":0,"run_at":null,"attempt":1,"node_id":1,"claimed_at":"2026-12-04T19:54:53.926903+00:00","dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0},
{"task_id":7,"topic_id":1,"identifier":"superseding","state":"ready","priority":0,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0},
{"task_id":8,"topic_id":1,"identifier":"ready","state":"ready","priority":0,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":null,"failures":0,"first_failed_at":null,"expiries":0},
{"task_id":9,"topic_id":1,"identifier":"keyed","state":"ready","priority":5,"run_at":null,"attempt":0,"node_id":null,"claimed_at":null,"dedup_key":"keyed-dedup","failures":0,"first_failed_at":null,"expiries":0}
]$seed$);

INSERT INTO ${pgtasks_schema}.topic_count OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.topic_count, $seed$[
{"topic_id":1,"taken_at":"2026-12-04T19:54:53.936752+00:00","scheduled":1,"retrying":1,"ready":3,"active":1,"suspended":1,"dead_letters":1,"due":1,"next_run_at":"2026-12-04T19:54:53.92456+00:00","oldest_ready_at":"2026-12-04T19:54:53.930705+00:00","failing":2,"oldest_failing_at":"2026-12-04T19:54:53.919176+00:00"}
]$seed$);

INSERT INTO ${pgtasks_schema}.lease OVERRIDING SYSTEM VALUE
SELECT * FROM json_populate_recordset(NULL::${pgtasks_schema}.lease, $seed$[
{"name":"housekeeping","node_id":1,"acquired_at":"2026-12-04T19:54:53.936752+00:00","expires_at":"2026-12-04T19:55:23.936752+00:00"}
]$seed$);

SELECT setval(pg_get_serial_sequence('${pgtasks_schema}.topic', 'id'), coalesce(max(id), 0) + 1, false) FROM ${pgtasks_schema}.topic;
SELECT setval(pg_get_serial_sequence('${pgtasks_schema}.node', 'id'), coalesce(max(id), 0) + 1, false) FROM ${pgtasks_schema}.node;
SELECT setval('${pgtasks_schema}.task_id_seq', coalesce(max(id), 0) + 1, false) FROM ${pgtasks_schema}.task;
