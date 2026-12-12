# pgtasks

> [!WARNING]
> **pgtasks is deprecated and no longer maintained.** Its successor is
> [Varde](https://github.com/khopland/varde), a Postgres-native durable task queue for Java 25 and
> Spring Boot 4. Use Varde for new projects. Varde is not a drop-in replacement: its API, schema
> and modules are different, so moving an application over means porting its topics and handlers.
> The released pgtasks versions (up to 0.4.0) stay on Maven Central, but they will get no fixes,
> including security fixes.

A task queue in the Postgres database you already run. You push a task in the same transaction
as the data change it reacts to, so there is no outbox table and no two-phase commit. Workers on
any number of nodes claim batches with `SKIP LOCKED`, and the engine takes care of retries, dead
letters, housekeeping, metrics and tracing.

```java
// Push, in the transaction that saves the tax return
@Transactional
public void register(TaxReturn taxReturn) {
    returns.save(taxReturn);
    tasks.push(ASSESSMENT, taxReturn.id(), new AssessmentRequest(taxReturn.id()));
}

// Handle, once the transaction has committed, on whichever node claims it
@Bean
TaskConfigurer assessmentTasks(Assessor assessor) {
    return tasks -> tasks.eachTask(ASSESSMENT, task -> assessor.assess(task.payload()));
}
```

The handler succeeds when it returns and fails when it throws. A failed task is retried with
backoff, starting at 10 s and doubling up to 30 minutes, for 7 days. After that it goes to the
dead letters, where an operator can revive or discard it. Nothing else needs configuring.

## Status

pgtasks is pre-1.0. Before 1.0, a minor version may break the API; the
[changelog](CHANGELOG.md) says what changed. From 0.3.0 onward, the schema only ever moves forward,
with migrations the store applies itself.

### Compatibility tiers (for 1.0+)

- **Application API (`pgtasks-api`, core `pgtasks-engine`, `pgtasks-spring-boot-starter`, shipped extensions):** strict SemVer binary and source compatibility across minor releases, enforced by `japicmp`.
- **Extension API (`io.github.khopland.pgtasks.engine.extension`):** incubating until 1.0; from 1.0, SemVer-stable for callers, while engine-implemented interfaces (`ExtensionContext`, `Job`, `Channel`, `ExtensionData`, `PushHook.Pushing`, `CompletionHook.Completing`) may gain methods in minor releases (call them, don't implement them).
- **Store SPI (`pgtasks-spi`):** for store implementations only, not applications. Evolves separately from `pgtasks-api` (new operations are added with default methods or capabilities where practical, verified against `pgtasks-test`).

## Requirements

- Java 25. The engine uses scoped values and virtual threads.
- PostgreSQL 17 to 19. CI runs the Postgres tests on each of them, and the store refuses to start on an older server. See [Postgres versions](docs/operations.md#postgres-versions).
- Spring Boot 4.1 or 4.2 for the starter, which is optional. The starter is built and tested on 4.2, and the examples run on 4.1. The engine itself depends on no framework.

## Modules

Import the BOM, then add modules without versions:

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>io.github.khopland.pgtasks</groupId>
      <artifactId>pgtasks-bom</artifactId>
      <version>0.4.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

| Module | What it is |
|---|---|
| `pgtasks-spring-boot-starter` | Spring Boot: one engine from every `TaskConfigurer` bean, YAML overrides, Spring transactions, Actuator endpoint and health, Micrometer. Most applications need only this. |
| `pgtasks-engine` | The engine, without Spring: builder, configurers, retries, housekeeping, `TaskTester`. |
| `pgtasks-postgres` | The Postgres store and its schema. |
| `pgtasks-memory` | An in-memory store for local runs and fast tests. It passes the same TCK as Postgres. |
| `pgtasks-rate-limit` | Per-topic claim limits built on the extension hooks: per node, or across nodes with a shared sliding or strict rolling window and live overrides. |
| `pgtasks-recurring` | Recurring tasks on cron schedules, built on the extension hooks: each run is pushed once across the cluster. |
| `pgtasks-circuit-breaker` | A per-node or cluster-wide circuit breaker built on the extension hooks: a topic whose recent tasks mostly fail stops claiming and probes with one task at a time. |
| `pgtasks-rollup` | Daily outcome rollups and year-over-year comparisons built on the extension hooks and data: exact counts surviving retention purges with zero cross-node write contention. |
| `pgtasks-fanin` | Event-driven fan-in barriers built on the extension hooks and data: triggers a join task atomically inside the final child's completion transaction with zero polling. |
| `pgtasks-feed` | Feeds read across the cluster, built on the extension hooks: one node at a time reads each partition of a JSON Feed, Atom feed, Kafka topic or any source with a cursor, which moves in the commit that pushes what was read. Pause, seek, reset and read again. Queues whose broker keeps the position, and, at most once, publish and subscribe with none. `pgtasks-feed-test` has the TCKs for a source of your own. |
| `pgtasks-feed-kafka` | A Kafka topic as a feed: each partition read by one node at a time from an offset pgtasks keeps, so it can be moved, sought by time and replayed. |
| `pgtasks-feed-sqs` | An Amazon SQS queue as a feed: received on lanes across the cluster, each message deleted once the tasks made from it have committed. |
| `pgtasks-feed-web` | Feeds from the web: Atom, RSS and JSON Feed documents (walking back through older pages, reporting gaps), Server-Sent Events resumed by `Last-Event-ID`, and JSON Text Sequence, NDJSON or length-prefixed logs read from a file or by HTTP range. |
| `pgtasks-flow` | Durable workflows (incubating) written as plain Java: steps, waits for timers and signals, child workflows, parallel branches and compensation, journaled in Postgres so a run resumes where it stopped on any node. Starts in your transaction; `transact` steps commit with your data. |
| `pgtasks-crypto` | Payload encryption: a codec that encrypts what any codec stores with AES-GCM, so task payloads, their history and dead letters, and workflows' journals hold ciphertext. Key ids for rotation, keys per subject for crypto-shredding: delete a customer's key and their data is unreadable everywhere. |
| `pgtasks-http` | Standalone operator REST API and web dashboard over `jdk.httpserver`, for non-Spring applications (and sharing the dashboard assets with `pgtasks-spring-boot-starter`). |
| `pgtasks-micrometer` | Metrics and tracing through Micrometer Observation, and gauges of each feed partition's lag, cursor age and failing reads. |
| `pgtasks-jackson` | JSON payloads with Jackson 3, for payload types without a codec of their own. |
| `pgtasks-junit` | A JUnit Jupiter extension: an engine per test on the in-memory store, with a manual clock, and `@EveryStore` to run an extension's tests on every store. |
| `pgtasks-test` | The store TCK, for a store of your own, and a real Postgres per test run without Docker. |
| `pgtasks-api` | What application code sees: `TopicRef`, `Tasks`, handlers, `Decision`, operator views. |
| `pgtasks-spi` | What stores and integrations implement. Applications never need it directly. |

## Quick start with Spring Boot

Add `pgtasks-spring-boot-starter` and use the application's Postgres `DataSource`. The `pgtasks`
schema is created on startup; `pgtasks.schema` names another.

```java
public final class AssessmentTopics {
    public static final TopicRef<AssessmentRequest> ASSESSMENT = TopicRef.of("assessment", AssessmentRequest.class);
}

@Configuration
class AssessmentTasks {
    @Bean
    TaskConfigurer assessmentTasks(Assessor assessor) {
        return tasks -> tasks.eachTask(ASSESSMENT, task -> {
            Assessment result = assessor.assess(task.payload());
            task.push(NOTIFY, task.identifier(), new Notice(result));   // committed with this task's completion
        }, topic -> topic.concurrency(4).ordering(Ordering.SINGULAR_BY_IDENTIFIER));
    }
}
```

Records and other payload types without a codec are stored as JSON when Jackson is on the
classpath. Binary formats such as Protobuf take `PayloadCodec.binary(Invoice::toByteArray, Invoice::parseFrom)`,
stored as Base64 text. To push from anywhere, inject `Tasks`:

- `tasks.push(...)` joins the current transaction and throws if there is none.
- `tasks.on(connection).push(...)` joins the transaction on an explicit JDBC connection.
- `tasks.independently().push(...)` commits on its own.

For a web dashboard over the Actuator endpoint, set `pgtasks.dashboard.enabled=true` and open
`/pgtasks/` ([Dashboard](docs/operations.md#dashboard)).

Only what differs per environment goes in YAML:

```yaml
pgtasks:
  topics:
    assessment: { concurrency: 16, retry.give-up-after: 2d }
```

A topic or setting that no code defines fails startup, so a typo can't go unnoticed. Every
property is listed in [Spring Boot properties](docs/operations.md#spring-boot-properties).

## Quick start without Spring

```java
JdbcTransactions transactions = new JdbcTransactions(dataSource);
TaskEngine engine = TaskEngine.builder()
    .dataSource(dataSource)                    // Postgres; or .store(new InMemoryTaskStore()) for local runs
    .transactions(transactions)                // what tasks.push(...) joins
    .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
    .configure(new AssessmentTasks(assessor))  // a TaskConfigurer
    .build()
    .start();

transactions.inTransaction(connection -> {
    returns.save(connection, taxReturn);
    engine.tasks().push(ASSESSMENT, taxReturn.id(), new AssessmentRequest(taxReturn.id()));  // same commit
    return null;
});

engine.close();                                // drains running batches, then stops
```

## Further reading

- [Quickstart](examples/quickstart/README.md): a runnable Spring Boot application and a five-minute tour.
- [Tenant quota](examples/tenant-quota/README.md): an extension of your own, written outside pgtasks and tested on every store.
- [A worker in Python](examples/python-worker/README.md): runs handlers for pgtasks topics outside the JVM, over the SQL functions alone.
- [A segmented JSON log](examples/feed-json-seq/README.md): a feed source of your own, written outside pgtasks and tested with the source TCK.
- [When to use pgtasks, and when not](docs/choosing.md): what it is good at, where another tool fits better, and how it compares with db-scheduler, JobRunr, Quartz and brokers.
- [Concepts](docs/concepts.md): topics, pushing, handlers and decisions, ordering, insertion and retries.
- [Patterns](docs/patterns.md): effects that must happen exactly once, fan-out and fan-in, producers and consumers in separate services, one application deployed as several worker pools.
- [Pushing and working from SQL](docs/sql.md): `pgtasks.push` from any language, psql or `pg_cron`; `pgtasks.create_trigger`, which turns a table's inserts into tasks in the same commit; and `claim`, `complete` and `fail` for workers in other languages.
- [Integrations and SPI cookbook](docs/integrations.md): batch HTTP prefetchers, atomic feed ingestion, MDC and header propagation, and thin organization starters.
- [Testing](docs/testing.md): the JUnit extension, `TaskTester` (draining one step alone, delivering tasks twice), and Spring tests.
- [Durable workflows](docs/flows.md): workflows as plain Java with `pgtasks-flow`: what each call guarantees, the rules for replay-safe code, changing code under runs in flight, sagas, children, testing with `FlowTester`.
- [Encrypting payloads](docs/encryption.md): `pgtasks-crypto`, key rotation, crypto-shredding, and what is and isn't encrypted.
- [Writing an extension](docs/extensions.md): adding a feature through the engine's hooks: claim gates, push and completion hooks, batch listeners, jobs, channels, settings, its own data in the store, and operator views.
- [Writing a feed source](docs/feed-sources.md): reading a feed pgtasks has no module for: cursor, ack and live sources, composite cursors, and testing one with the TCKs.
- [Operations](docs/operations.md): schema, endpoint, dashboard, health, metrics and alerts, dead letters, retention, pool sizing and deploys.
- [Migrating from 1.x](docs/migrating-from-1.x.md): mapping the concepts and running beside 1.x.
- [Changelog](CHANGELOG.md) and [how releases are made](RELEASING.md).
- Benchmarks: [the schema](docs/benchmarks/2026-11-20-schema.md), [wake-ups, throughput ceiling and latency](docs/benchmarks/2026-11-22-notify-and-throughput.md), and [workflows](docs/benchmarks/2026-12-07-flows.md).

## Contributing

Bug reports and questions go in the [issues](https://github.com/khopland/pgtasks/issues), and
pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) says how to build and test, and
what a change needs. Report a security problem privately instead, as
[SECURITY.md](SECURITY.md) describes.

## License

[Apache License 2.0](LICENSE). pgtasks started as a rewrite of
[Skatteetaten's task library](https://github.com/Skatteetaten/skatteprosessen-task) (1.x) and
keeps its license. 1.x stays in that repository.
