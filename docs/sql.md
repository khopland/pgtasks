# Pushing from SQL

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

## Rights

`pgtasks.push` runs with the rights of the schema's owner (`SECURITY DEFINER`, with a fixed
`search_path`), so a role that pushes needs no rights on the tables, only these:

```sql
GRANT USAGE ON SCHEMA pgtasks TO orders_service;
GRANT EXECUTE ON FUNCTION pgtasks.push TO orders_service;
```

EXECUTE is revoked from `PUBLIC`, so no other role can push. A trigger pushes as whoever writes
the row, so every role that writes to a table with a trigger needs the same two grants.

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
