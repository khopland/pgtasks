# Integrations and SPI cookbook

Applications and platform teams integrate with pgtasks through its public interfaces —
`BatchResource`, `Tasks`, `TaskObserver`, `LegacyImport`, and the Spring starter's bean wiring —
without modifying or forking the engine. The recipes below show five common patterns.

## Batch HTTP prefetcher as a `BatchResource`

When a handler needs remote data for every task in a batch, making one HTTP call per task wastes
round trips. Open a `BatchResource` to fetch the whole batch in one bulk call, revise outcomes in
`review` if a prerequisite is missing, write same-database effects in `beforeCommit`, and trigger
best-effort external notifications in `afterCommit`:

```java
final class PartyLookup implements BatchResource<Map<String, Party>> {

    private final PartyClient client;

    PartyLookup(PartyClient client) {
        this.client = client;
    }

    @Override
    public Map<String, Party> open(TopicRef<?> topic, List<Task<?>> tasks) {
        List<String> ids = tasks.stream().map(Task::identifier).distinct().toList();
        return client.fetchAll(ids);
    }

    @Override
    public Decisions review(Map<String, Party> parties, Decisions decisions) {
        Decisions revised = decisions;
        for (Decisions.Verdict v : decisions.verdicts()) {
            if (v.decision().continues() && !parties.containsKey(v.task().identifier())) {
                revised = revised.revise(v.task(), Decision.later(Duration.ofMinutes(1)));
            }
        }
        return revised;
    }

    @Override
    public void beforeCommit(Map<String, Party> parties, Decisions finalDecisions, Connection connection) throws SQLException {
        for (Task<?> task : finalDecisions.continuing()) {
            // Write audit rows or local projections on the completion connection.
        }
    }

    @Override
    public void afterCommit(Map<String, Party> parties, Decisions finalDecisions) {
        for (Task<?> task : finalDecisions.continuing()) {
            client.notifyProcessed(task.idempotencyKey(), task.identifier());
        }
    }
}
```

Attach it to the topic and read the prefetched map inside the handler:

```java
tasks.topic(ASSESSMENT, batch -> {
    Map<String, Party> parties = batch.resource(partyLookup);
    return batch.decide(task -> {
        Party party = parties.get(task.identifier());
        return party == null ? Decision.later(Duration.ofMinutes(1)) : assess(task, party);
    });
}, options -> options.resources(partyLookup));
```

If the opened context implements `AutoCloseable`, the engine closes it after the batch finishes,
whether it committed or rolled back.

## Atomic feed-to-task ingestion

A feed consumer that polls an Atom feed, Kafka topic, or change log can advance its cursor and
enqueue tasks in one JDBC transaction with `tasks.on(connection)`. If the commit fails, neither the
cursor nor the tasks move:

```java
void ingestPage(DataSource dataSource, Tasks tasks, List<FeedEntry> entries, long nextOffset) throws SQLException {
    List<Creation<EventPayload>> creations = entries.stream()
        .map(entry -> Creation.of(entry.aggregateId(), entry.toPayload()))
        .toList();
    try (Connection connection = dataSource.getConnection()) {
        connection.setAutoCommit(false);
        try (PreparedStatement cursor = connection.prepareStatement(
                "UPDATE feed_cursor SET last_offset = ? WHERE feed = ?")) {
            cursor.setLong(1, nextOffset);
            cursor.setString(2, "orders");
            cursor.executeUpdate();
            tasks.on(connection).push(ORDER_EVENTS, Insertion.APPEND, creations);
            connection.commit();
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        }
    }
}
```

Because `tasks.on(connection)` does not own the commit, it emits `NOTIFY` inside the transaction —
well suited to a single-writer feed consumer. Under high concurrency from many web threads, prefer
`tasks.push(...)` inside a bound transaction (`@Transactional` or `JdbcTransactions`) so the engine
notifies after the commit.

## Correlation and MDC header propagation

Carry correlation ids, tenant ids, or call chains across every topic hop without passing them in
payloads. With Spring Boot, list the MDC keys in configuration:

```yaml
pgtasks:
  mdc-headers: [correlationId, tenantId]
```

Without Spring, pass `TaskObserver.mdc(List.of("correlationId", "tenantId"))` to
`TaskEngine.builder().observer(...)`. Any listed key present in SLF4J's `MDC` at push time is
stored as a task header and restored while the handler runs — and automatically picked up again by
downstream `task.push(...)` calls.

To propagate non-MDC context (such as a `ScopedValue` or security context), implement
`TaskObserver` directly:

```java
final class TenantObserver implements TaskObserver {

    static final String HEADER = "x-tenant";

    @Override
    public PushObservation pushing(TopicRef<?> topic, int tasks) {
        String tenant = TenantContext.currentOrNull();
        Map<String, String> headers = tenant == null ? Map.of() : Map.of(HEADER, tenant);
        return new PushObservation() {
            @Override public Map<String, String> headers() { return headers; }
            @Override public void close() {}
        };
    }

    @Override
    public BatchObservation batch(TopicRef<?> topic, List<Task<?>> tasks) {
        return new BatchObservation() {
            @Override
            public TaskObservation task(Task<?> task) {
                return new TaskObservation() {
                    @Override
                    public Scope open() {
                        return task.header(HEADER).map(TenantContext::open).orElse(Scope.NONE);
                    }
                };
            }
        };
    }
}
```

With Spring, expose custom `TaskObserver` instances as beans; the starter combines them with
`pgtasks.mdc-headers` and Micrometer via `TaskObserver.composite(...)`.

## Incremental topic-by-topic migration from Task 1.x

Because pgtasks uses its own schema (`pgtasks`) and coordinates, it can run alongside Task 1.x in
the same application while you move one topic at a time. Use `LegacyImport.preview(...)` to inspect
counts and validate mappings without creating topics or writing rows, then migrate a single topic
with `Options.withTopics(...)`:

```java
LegacyImport.Options options = LegacyImport.Options.defaults()
    .withTopics(Set.of("ASSESSMENT")::contains)
    .withLegacyZone(ZoneId.of("Europe/Oslo"))
    .withHistory()
    .withHistoryBatchSize(25_000);

// 1. Dry-run: validates names, checks skipped topics, writes nothing.
LegacyImport.Preview preview = LegacyImport.preview(dataSource, options);
log.info("Will import {} unfinished, {} finished (skipped: {})",
    preview.totalUnfinished(), preview.totalFinished(), preview.skipped());

// 2. Stop 1.x processing for ASSESSMENT, then copy unfinished tasks + chunked history.
LegacyImport.Report report = LegacyImport.run(dataSource, options);
```

- `withTopics(...)` filters which 1.x topic names are considered, so unmigrated topics stay untouched
  on 1.x and don't need name mappings yet.
- `withLegacyZone(...)` interprets naive 1.x `timestamp without time zone` columns in the zone the
  legacy application wrote them in (UTC by default); `timestamptz` columns pass through unchanged.
- `withHistoryBatchSize(...)` copies finished rows in `sequence`-ordered transactions after the
  unfinished tasks commit, keeping WAL and lock duration bounded on large history tables.

See [Migrating from 1.x](migrating-from-1.x.md) for the full concept mapping and checklist.

## Thin organization starter

Platform teams that standardize conventions across many services can package a thin Spring Boot
auto-configuration module on top of `pgtasks-spring-boot-starter`. `TaskAutoConfiguration`
automatically picks up every `Extension`, `TaskObserver`, `TaskConfigurer`, and `TaskGlobals` bean
in the context:

```java
@AutoConfiguration(before = TaskAutoConfiguration.class)
public class OrgPgTasksAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    CircuitBreaker orgCircuitBreaker() {
        return new CircuitBreaker();
    }

    @Bean
    @ConditionalOnMissingBean
    RateLimit orgRateLimit() {
        return new RateLimit();
    }

    @Bean
    @ConditionalOnMissingBean
    TaskObserver orgTenantObserver() {
        return new TenantObserver();
    }

    @Bean
    @ConditionalOnMissingBean
    PartyLookup partyLookup(PartyClient client) {
        return new PartyLookup(client);
    }
}
```

Register it in `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`:

```text
com.example.platform.pgtasks.OrgPgTasksAutoConfiguration
```

Services depend on the organization starter, inherit the shared extensions, observers, and batch
resources, and only declare their own `TaskConfigurer` beans and per-environment YAML overrides.
See [Writing an extension](extensions.md) for adding custom hooks, jobs, settings, and operator
views.
