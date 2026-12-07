# A worker in Python

[`pgtasks_worker.py`](pgtasks_worker.py) runs handlers for pgtasks topics from Python, over the
[SQL worker functions](../../docs/sql.md#workers-in-any-language) alone: about 150 lines on
psycopg 3, with wake-ups by `LISTEN`, a heartbeat thread, retries with a doubling backoff, dead
letters, and a clean shutdown that gives running tasks back. Copy it into your project and adapt
it; it isn't a published package.

[`example.py`](example.py) sends invoices:

```shell
export DATABASE_URL=postgresql://app:secret@localhost:5432/app
uv run --with 'psycopg[binary]' example.py
```

The schema must be there already: a pgtasks application applies it at startup, or apply it with
Flyway, Liquibase or psql (see [Operations](../../docs/operations.md#the-schema)). The worker
registers `invoice.send` when it starts, as a JVM node registers its topics. Then push from
anywhere:

```sql
SELECT pgtasks.push('invoice.send', 'invoice-42', '{"invoice": 42, "to": "ada@example.com"}');
SELECT pgtasks.push('invoice.send', 'invoice-43', '{"invoice": 43, "to": "bob@example.com", "flaky": true}');
SELECT pgtasks.push('invoice.send', 'invoice-44', '{"invoice": 44}');
```

The first is sent at once, the second fails its first attempt and is sent 5 seconds later, and the
third becomes a dead letter, which the dashboard and the operator API show as any other.
