# Order service: pgtasks in a realistic application

An order service built on pgtasks the way an outside team would use it: the Spring Boot starter
from the BOM, Flyway, Spring Security, Actuator, Micrometer with tracing, and the dashboard. It
exists to find what the library's own tests can't; what it found is in [FINDINGS.md](FINDINGS.md).

It is a standalone Maven project, not a module of the root build.

## The flow

```
POST /orders ──► orders.payment
   (one tx)  ├─► orders.stock
             └─► orders.ship  (waits with later() until the order is paid and reserved)
                    └─► customer.notify "shipped", and "feedback" 30 s later (delayed)
declined payment ──► orders.ship REPLACE (cancel: release stock, waits with later() for the stock step)
                        └─► customer.notify "declined"
carrier's tracking feed (JSON Feed, read by one node at a time) ──► orders.delivered ──► customer.notify "delivered"
orders.reconcile: about every minute, once per cluster (each run pushes the next), counts orders in flight > 5 min
```

| Topic | Handler | Settings |
|---|---|---|
| `orders.payment` | gateway call per task, `decideConcurrently(16)`; 5xx/timeout → `failed`, not counted (`Retry.notCounting`), 429 → `failed(e, Retry-After)`, not counted either, 402 → cancel | dedup key `pay:<id>`, backoff 2 s..1 min, gives up after 1 h (YAML) |
| `orders.stock` | stock reservation in our own tables, staged in a `BatchResource` (`StagedWrites`) | |
| `orders.ship` | carrier call once the order is paid and reserved (`later(2 s)` until then); 422 → `failed` (3 attempts, then dead letter) | |
| `orders.delivered` | pushed by the feed `carrier`; records `delivered_at`, tells the customer; an order that isn't ours is `filtered` | dedup key `delivered:<feed item id>` |
| `customer.notify` | mailer call | `SINGULAR_BY_IDENTIFIER` per customer, dedup keys |
| `orders.reconcile` | counts stuck orders, then pushes the next run a minute later (SUPERSEDE) | |

Every write to our own tables from a handler goes through `StagedWrites`, a `BatchResource` that
runs the SQL on the completion's connection, so it commits exactly when the task's decision does.
Calls to partners carry `task.idempotencyKey()` as `Idempotency-Key`.

### The profile `flow`: the order as a workflow

With `--spring.profiles.active=flow`, an order is one workflow run (`pgtasks-flow`,
[`OrderWorkflow`](src/main/java/com/example/orders/OrderWorkflow.java)) instead of the payment,
stock and ship tasks that wait for each other with `later()`:

```
POST /orders (one tx: the order and its run) ─► reserve (transact) ─► charge (call) ─┬─ declined ─► cancel (transact)
                                                                                    └─ paid (transact) ─► ship (call) ─► shipped (transact)
                                                                                                          ─► await "delivered" (signalled from orders.delivered)
```

The same tables, partners and notifications, so `scripts/verify.sh` checks both the same way.
Each write to our tables is a `transact` step, committed exactly once with its checkpoint, and
the notification tasks it pushes (`tasks.on(connection)`) commit with it. Partner calls are
`call` steps, whose idempotency key is the same on every attempt; one that is down or throttles
is tried again, a refusal is final. A carrier that rejects a shipment fails the run: fix the
cause, then Retry it in the dashboard's Workflow runs, and it goes on from the shipment. The
dashboard's Workflow runs and Workflow journal views show where each order is, and the
`flow.order` topic its activations.

The flow tables are migrated by a Flyway instance of their own (`flyway_flow_history`, see
`PgtasksConfig`), like the pgtasks schema.

```bash
for n in 1 2 3; do scripts/cluster.sh start $n --spring.profiles.active=flow; done
```

### The carrier's tracking feed

The carrier doesn't call us back: it publishes deliveries as a JSON Feed (`/tracking/feed.json`,
500 to a document, newest first, older ones through `next_url`), and `DeliveryTasks` reads it with
`pgtasks-feed-web`'s `WebFeedSource` as the feed `carrier`. One node at a time reads it, about
every second (a `304` while nothing is new), and the tasks for a page of deliveries are pushed in
the transaction that moves the feed's cursor, so a delivery is neither lost nor pushed twice when
a node dies or the carrier is down; reads that fail are retried with backoff. A read walks back at
most 20 documents to where it left off, 10,000 deliveries: a longer backlog would be logged as a
gap. The feed's page size comes from `application.yml` (`pgtasks.topics.feed.carrier`).

Operators see the feed in the dashboard's Feeds view (its cursor, the last read, failures) and can
pause it, read it now, or move its cursor to a time and replay from there; `/actuator/health` has
a `feeds` component that lists failing partitions, and Prometheus gets `pgtasks_feed_*` gauges
(`pgtasks_feed_failing_seconds` is what to alert on).

### Schema and roles

Two Postgres roles, as a team with a DBA has them: `orders_owner` runs all migrations, the
application runs as `orders_app` without DDL rights. Both schemas go through Flyway
(`PgtasksConfig.migrations`): the pgtasks files with a Flyway instance of their own
(`flyway_pgtasks_history` in schema `pgtasks`), then the application's migrations, which grant
`orders_app` USAGE on `pgtasks` and EXECUTE on `create_topic`. Table and sequence grants come from
`ALTER DEFAULT PRIVILEGES` in `docker/init.sql`. The engine runs with `pgtasks.schema-mode: validate`.

## Running it

Requirements: Java 25, Maven, Docker (colima works).

```bash
# 1. pgtasks itself, at the snapshot this example uses
(cd ../.. && mvn install -DskipTests)

# 2. the app
mvn package

# 3. Postgres, the partner stub, three instances (8081-8083)
docker compose up -d --wait
java stub/Stub.java > run/stub.log 2>&1 &
for n in 1 2 3; do scripts/cluster.sh start $n; done
```

- API: `curl -u api:api -H 'Content-Type: application/json' -d '{"requestId":"r1","customerId":"c-1","lines":[{"sku":"sku-1","quantity":2}]}' localhost:8081/orders`
- Dashboard: <http://localhost:8081/pgtasks/>, user `ops`/`ops`.
- Prometheus: `localhost:8081/actuator/prometheus`; health: `localhost:8081/actuator/health`.
- Operator calls from the shell, with the dashboard's session and CSRF token: `scripts/ops.sh 8081 POST topics/orders.ship/revive '{"all":"true"}'`.
- The stub: `curl -XPOST 'localhost:9091/config?fail=1.0'` (every call 500), `?down=true` (connection refused, the tracking feed too), `?reject=0`, `?deliver=60` (parcels arrive a minute after booking; 10 s unless set); `curl localhost:9091/stats`; the tracking feed: `curl localhost:9090/tracking/feed.json`.

### Load, chaos, verification

```bash
java scripts/LoadGen.java --rate 40 --minutes 32 --burst-every 120 --burst 600 > run/load.log &
scripts/chaos.sh &            # kill -9, Postgres restart, partner outage, rolling restart; see the script
# when the load is done and the queues have drained:
scripts/verify.sh
```

The load generator places 40 orders a second, with a burst of 300 a second for 2 s every 2
minutes, spread round robin over the instances (skipping one that refuses connections), and
resends 2 % of requests with an earlier request id. `verify.sh` checks every order's final state,
stock bookkeeping, notifications, the stub's side effects per order and idempotency key, that
every delivery in the tracking feed was recorded and told, what is left in the queues, and that
the reconcile task ran about once a minute.

### Tests

`mvn test` runs `OrderFlowTest` (the real configurers on the in-memory store with
`TaskEngineExtension`, fake partners, the tracking feed as a `MemoryFeed`, and staged SQL recorded
instead of run) and
`OrderServicePostgresTest` (Testcontainers: an order and its tasks commit and roll back together,
the runtime role without DDL rights, the feed's settings from `application.yml`). With colima, Testcontainers needs
`DOCKER_HOST=unix://$HOME/.config/colima/default/docker.sock TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock`.
