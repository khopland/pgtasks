# Pushing and working from SQL

Any program that can run SQL against the database can push a task: a Python or Go service, a
Node script, psql, `pg_cron`, or a trigger on a table. The task is written in the caller's
transaction, so it commits or rolls back with the caller's own writes, and it is the same row a
JVM producer writes: any node with a handler for the topic runs it, woken when the transaction
commits.

The functions are part of the schema and come with it, whichever way it is applied (the built-in
runner, Flyway, Liquibase or a DBA pipeline). The examples use the default schema `pgtasks`; with
a [named schema](operations.md#naming-the-schema) they live in that schema instead.

## `pgtasks.push`

```sql
SELECT pgtasks.push('invoice.send', 'invoice-42', '{"invoice": 42}');
```

The first three arguments are the topic, the identifier and the payload. The rest are optional and
are best passed by name:

```sql
SELECT pgtasks.push('invoice.send', 'invoice-42', '{"invoice": 42}',
                    insertion => 'supersede',
                    delay => interval '5 minutes',
                    reference => 'order-17',
                    headers => '{"tenant": "acme"}');
```

| Argument | Type | Default | As in Java |
| --- | --- | --- | --- |
| `topic` | `text` | | `TopicRef.name()` |
| `identifier` | `text` | | `Creation.identifier()` |
| `payload` | `text` | `NULL` | the payload, already encoded |
| `insertion` | `text` | `'append'` | `Insertion`: `append`, `supersede`, `replace` or `coalesce` |
| `delay` | `interval` | `NULL` | `Creation.withDelay` |
| `run_at` | `timestamptz` | `NULL` | `Creation.withRunAt` |
| `suspended` | `boolean` | `false` | `Creation.asSuspended` |
| `priority` | `integer` | `0` | `Creation.withPriority` |
| `dedup_key` | `text` | `NULL` | `Creation.withDedupKey` |
| `reference` | `text` | `NULL` | `Creation.withReference` |
| `headers` | `jsonb` | `NULL` | `Creation.withHeaders`, as an object of strings |
| `group_key` | `text` | `NULL` | `Creation.withGroup` |
| `ttl` | `interval` | `NULL` | `Creation.withTtl` |
| `expires_at` | `timestamptz` | `NULL` | `Creation.withExpiresAt` |
| `payload_type` | `text` | `NULL` | `PayloadCodec.type()` |

It refuses what a `Creation` refuses: an empty identifier, more than one of `delay`, `run_at` and
`suspended`, both `ttl` and `expires_at`, and keys over 2048 bytes.

It returns the task's id. With `coalesce`, that is the waiting task that took the new payload, if
there was one. It returns `NULL` when `dedup_key` belongs to an unfinished task already, where a
Java push says `DUPLICATE`.

**The payload** is stored as it is given, so it must be what the topic's codec decodes. For a
Jackson codec that is JSON, such as `jsonb_build_object('invoice', 42)::text`; for
`PayloadCodec.string()` any text.

**Insertions** do what [`Insertion`](concepts.md) describes, and take the same locks as the Java
store: a SQL push and a JVM push of the same identifier, other than `append`, wait for each other.
Push several identifiers from one transaction in the same order everywhere, as with Java.

**The topic** must be registered: by a node that runs it, by `pgtasks.create_trigger`, or with
`SELECT pgtasks.create_topic('invoice.send')`. An unknown topic fails the push, as in Java, so a
misspelt topic doesn't queue tasks that nobody runs.

**What doesn't run:** the engine's push hooks, such as fan-in or a quota extension, the push
metrics and tracing, and `maxPayloadLength` live in the JVM, so a SQL push skips them.

**Wake-ups:** the push notifies the nodes when its transaction commits, as `tasks.on(connection)`
does. Postgres serializes the commits of transactions that notify (see
[Wake-ups and the notify lock](operations.md#wake-ups-and-the-notify-lock)), which matters only at
thousands of pushing commits a second.

## `pgtasks.create_trigger`

A trigger turns writes to a table into tasks, in the same commit, with no application code at all:

```sql
SELECT pgtasks.create_trigger('orders', 'order.created');
```

Each row inserted into `orders` becomes a task on `order.created`. Its identifier is the row's
primary key, its payload the row as a JSON object, with payload type `json`:

```json
{"id": 42, "status": "new", "customer": "ada"}
```

so a Jackson codec reads it as a record of the table's columns:

```java
record Order(long id, String status, String customer) {}
TopicRef<Order> CREATED = TopicRef.of("order.created", Order.class);
```

The headers `pgtasks-table` (`public.orders`) and `pgtasks-operation` (`INSERT`, `UPDATE` or
`DELETE`) say where the task came from.

The other arguments choose which writes push, and how:

```sql
SELECT pgtasks.create_trigger('orders', 'order.paid',
                              events => ARRAY['UPDATE'],
                              condition => 'OLD.status <> ''paid'' AND NEW.status = ''paid''',
                              insertion => 'supersede');
```

| Argument | Default | |
| --- | --- | --- |
| `table_name` | | The table, as `regclass`: `'orders'` or `'sales.orders'`. |
| `topic` | | The topic to push to. |
| `identifier` | the primary key | The column whose value is the identifier. A table without a single-column primary key needs one named. A row where it is null fails the write. |
| `events` | `ARRAY['INSERT']` | Any of `INSERT`, `UPDATE` and `DELETE`. A delete pushes the old row. |
| `insertion` | `'append'` | As for `pgtasks.push`. |
| `condition` | none | A trigger `WHEN` condition over `NEW` and `OLD`. |

It registers the topic and makes one row-level `AFTER` trigger per table and topic, named `pgtasks_<topic>`, and returns
its name. Calling it again for the same table and topic replaces the trigger. To remove it:

```sql
SELECT pgtasks.drop_trigger('orders', 'order.paid');
```

A row-level trigger pushes each row on its own, so a bulk insert of a million rows makes a million
pushes inside its statement. Fine for the writes an application makes; for imports, push in bulk
from Java or disable the trigger for the import.

## Workers in any language

A worker that isn't on the JVM runs tasks through five more functions. The
[Python worker](../examples/python-worker/README.md) is a complete one in about 150 lines.

```sql
SELECT pgtasks.register_worker('mailer-1', topics => ARRAY['invoice.send']);    -- once: its id, say 7
SELECT * FROM pgtasks.claim(7, 'invoice.send', 10);                             -- up to 10 tasks
SELECT pgtasks.complete(7, task_id, claim, output => 'sent');                   -- a task that succeeded
SELECT pgtasks.fail(7, task_id, claim, 'SMTP down', retry_in => interval '30 seconds');
SELECT pgtasks.fail(7, task_id, claim, 'no such invoice');                      -- a dead letter
SELECT pgtasks.heartbeat(7);                                                     -- at least every expiry / 4
SELECT pgtasks.unregister_worker(7);                                             -- at shutdown
```

**`register_worker(name, expiry, topics)`** registers the worker as a node, with version `sql`, so
the dashboard and `/actuator/tasks` list it beside the JVM nodes, and registers its topics, as a
JVM node's start does. `expiry` (default one minute) is how long it may go without a sign of life
before its tasks go to others. It returns the worker's id.

**`claim(worker, topic, max)`** returns up to `max` tasks, now active on the worker: `task_id`,
`claim`, `identifier`, `attempt`, `payload`, `payload_type`, `reference`, `headers`, `group_key` and
`created_at`. It takes ready tasks by priority, then push order, and skips tasks that other claims
hold, so any number of workers can claim at once. It is a sign of life too. Before it claims, it
gives the topic's tasks of workers past their expiry to others, with the JVM's backoff (30 seconds,
doubling, a dead letter the third time a worker dies under a task), and makes due delayed and
retrying tasks ready. So workers need no JVM node beside them.

**`complete(worker, task_id, claim, output, outcome)`** finishes a task as `succeeded` (the
default) or `filtered`, into the history the topic's retention keeps. **`fail(worker, task_id,
claim, error, retry_in, error_type)`** retries it after `retry_in`, counting the attempt, or without
`retry_in` makes it a dead letter for an operator to revive or discard. The worker chooses the
backoff and how many attempts are enough; the task's `attempt` says how many there were.

Both are fenced by the claim number: they return `false`, and change nothing, when the task isn't
that claim's any more because the worker was taken for dead and another claimed it. A worker that
gets `false` must not act on the task further. Its handler may still have run, so, as in Java,
make handlers safe to run twice.

**`heartbeat(worker)`** keeps a worker alive while its handlers run longer than its claims come.
It returns `false` once the worker has been deleted as dead; register again then.
**`unregister_worker(worker)`** gives the worker's running tasks back, ready at once and without
counting the attempt, and deletes it.

**Wake-ups:** listen on the channel `pgtasks_ready` (`<schema>_ready`), whose payload is the id of
a topic that got ready tasks, and claim on each notification, and also every few seconds, since a
notification is only a hint.

**Limits:** a SQL claim knows nothing of a JVM topic's settings: it has no SINGULAR orderings, no
fairness groups or caps, and no circuit breaker or rate limit. A SQL worker can't report progress
or see an operator's request to stop a task it runs ([long-running tasks](concepts.md#long-running-tasks)). Give a topic either JVM handlers or
SQL workers, not both. Retention, counts for the dashboard and the purge of history still need a
JVM node's housekeeping; without one, history is kept until you delete it.

## Rights

`pgtasks.push` runs with the rights of the schema's owner (`SECURITY DEFINER`, with a fixed
`search_path`), so a role that pushes needs no rights on the tables, only these:

```sql
GRANT USAGE ON SCHEMA pgtasks TO orders_service;
GRANT EXECUTE ON FUNCTION pgtasks.push TO orders_service;
```

EXECUTE is revoked from `PUBLIC`, so no other role can push. A trigger pushes as whoever writes
the row, so every role that writes to a table with a trigger needs the same two grants.

A worker's role needs EXECUTE on the worker functions, which run as the schema's owner too:

```sql
GRANT EXECUTE ON FUNCTION pgtasks.register_worker, pgtasks.claim, pgtasks.complete, pgtasks.fail,
                          pgtasks.heartbeat, pgtasks.unregister_worker TO mailer;
```

`create_trigger` and `drop_trigger` run with the caller's rights: making a trigger takes owning the
table. They are revoked from `PUBLIC` too; grant EXECUTE on them to the role that runs your
migrations, if that is not the schema's owner.

## Examples

Python with psycopg:

```python
with conn.transaction():
    conn.execute("INSERT INTO orders (id, customer) VALUES (%s, %s)", (42, "ada"))
    conn.execute("SELECT pgtasks.push('invoice.send', %s, %s)", ("order-42", json.dumps({"order": 42})))
```

Go with pgx:

```go
_, err := tx.Exec(ctx, "SELECT pgtasks.push($1, $2, $3, delay => $4::interval)",
    "reminder.send", "user-7", `{"user": 7}`, "24 hours")
```

`pg_cron`, every night at two:

```sql
SELECT cron.schedule('nightly-report', '0 2 * * *',
    $$SELECT pgtasks.push('report.build', 'nightly-' || current_date, insertion => 'replace')$$);
```
