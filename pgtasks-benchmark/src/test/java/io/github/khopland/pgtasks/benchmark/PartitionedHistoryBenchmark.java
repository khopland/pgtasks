package io.github.khopland.pgtasks.benchmark;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;

import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.postgres.PartitionedHistory;
import io.github.khopland.pgtasks.postgres.PostgresTaskStore;
import io.github.khopland.pgtasks.postgres.TaskSchema;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Compares the default unpartitioned {@code pgtasks.task} table against the opt-in
 * {@code PARTITION BY RANGE (id)} layout provisioned by {@link PartitionedHistory}:
 *
 * <ul>
 *   <li>bulk-loading N historical rows (99.9 % expired {@code succeeded}, 0.1 % {@code retainForever} {@code failed});</li>
 *   <li>idle poll latency (1,000 empty {@code SINGULAR_BY_IDENTIFIER} claims);</li>
 *   <li>{@code SINGULAR_BY_IDENTIFIER} claim + complete throughput with 4 workers;</li>
 *   <li>retention cleanup: unpartitioned batched {@code DELETE} vs. partitioned evacuate-to-{@code task_archive}
 *       + {@code DETACH PARTITION CONCURRENTLY} + {@code DROP TABLE}.</li>
 * </ul>
 *
 * <pre>
 * mvn -Pbenchmark -pl pgtasks-benchmark -am test -Dtest=PartitionedHistoryBenchmark \
 *     -Dsurefire.failIfNoSpecifiedTests=false -Dbenchmark.partitioned=true -Dbenchmark.partitioned.rows=1000000
 * </pre>
 *
 * <p>System properties: {@code benchmark.partitioned} (must be non-empty to run),
 * {@code benchmark.partitioned.rows} (default {@code 1000000}, scalable to {@code 100000000}),
 * {@code benchmark.partitioned.partitions} (default {@code 10}),
 * {@code benchmark.partitioned.claim-tasks} (default {@code 20000}),
 * {@code benchmark.partitioned.failed-every} (default {@code 1000}).
 */
@EnabledIfSystemProperty(named = "benchmark.partitioned", matches = ".+")
class PartitionedHistoryBenchmark {

    private static final int WORKERS = 4;
    private static final int CHUNK_SIZE = 500_000;
    private static final long ROWS = Long.getLong("benchmark.partitioned.rows", 1_000_000L);
    private static final int PARTITIONS = Integer.getInteger("benchmark.partitioned.partitions", 10);
    private static final int CLAIM_TASKS = Integer.getInteger("benchmark.partitioned.claim-tasks", 20_000);
    private static final int FAILED_EVERY = Integer.getInteger("benchmark.partitioned.failed-every", 1_000);

    private record Latency(double p50, double p99) {

        static Latency of(List<Double> millis) {
            List<Double> sorted = new ArrayList<>(millis);
            Collections.sort(sorted);
            return new Latency(sorted.get(sorted.size() / 2), sorted.get(Math.min(sorted.size() - 1, (int) (sorted.size() * 0.99))));
        }
    }

    private record LayoutResult(
        String layout,
        double loadSeconds,
        long bytesBeforeCleanup,
        Latency idlePoll,
        double singularTasksPerSecond,
        Latency claimLatency,
        Latency completeLatency,
        double cleanupMs,
        long rowsRemovedOrDropped,
        long archivedRows,
        long deadTuplesAfter,
        long bytesAfterCleanup
    ) {
    }

    @Test
    void compare_unpartitioned_and_partitioned_history() throws Exception {
        long stride = Math.max(1_000L, ROWS / PARTITIONS);
        int partitionCount = (int) ((ROWS + stride - 1) / stride);

        EmbeddedPostgres.Builder builder = EmbeddedPostgres.builder()
            .setServerConfig("shared_buffers", "1GB")
            .setServerConfig("work_mem", "16MB")
            .setServerConfig("maintenance_work_mem", "512MB")
            .setServerConfig("max_wal_size", "8GB")
            .setServerConfig("checkpoint_timeout", "30min")
            .setServerConfig("fsync", "off")
            .setServerConfig("synchronous_commit", "off")
            .setServerConfig("full_page_writes", "off");

        List<LayoutResult> results = new ArrayList<>();
        try (EmbeddedPostgres postgres = builder.start()) {
            results.add(runLayout(postgres, "unpartitioned", false, stride, partitionCount));
            results.add(runLayout(postgres, "partitioned (RANGE id)", true, stride, partitionCount));
        }
        writeReport(results, stride);
    }

    private static LayoutResult runLayout(EmbeddedPostgres postgres, String name, boolean partitioned,
                                          long stride, int partitionCount) throws Exception {
        String db = partitioned ? "bench_part" : "bench_plain";
        executeAdmin(postgres, "CREATE DATABASE " + db);
        try (HikariDataSource pool = pool(postgres, db)) {
            if (partitioned) {
                PartitionedHistory.install(pool, PartitionedHistory.Options.defaults()
                    .withPartitionStride(stride)
                    .withInitialPartitions(partitionCount + 3)
                    .withCreateArchiveTable(true));
            } else {
                TaskSchema.migrate(pool);
            }
            PostgresTaskStore store = new PostgresTaskStore(pool, SchemaMode.VALIDATE);
            store.prepare();

            int topic;
            int node;
            try (StoreTransaction tx = store.begin()) {
                topic = store.createTopic(tx, "bench");
                node = store.registerNode(tx, "bench-node", "bench");
                store.setRetention(tx, topic, Map.of(Outcome.SUCCEEDED, Period.ofDays(30)));
                tx.commit();
            }

            // 1. Bulk-load N expired historical rows (with 1 in FAILED_EVERY kept forever as 'failed').
            log("%s: loading %,d history rows (stride %,d)...", name, ROWS, stride);
            long loadStart = System.nanoTime();
            long expectedFailed = bulkLoad(pool, topic, ROWS);
            vacuumAnalyze(pool);
            double loadSeconds = (System.nanoTime() - loadStart) / 1e9;
            long bytesBefore = totalSchemaBytes(pool);
            log("  loaded in %.2f s, size %,d MB (expected failed: %,d)", loadSeconds, bytesBefore / 1_000_000, expectedFailed);

            // 2. Idle poll latency (1,000 empty SINGULAR_BY_IDENTIFIER claims).
            List<Double> idleLatencies = new ArrayList<>(1_000);
            for (int i = 0; i < 1_000; i++) {
                long before = System.nanoTime();
                try (StoreTransaction tx = store.begin()) {
                    store.claim(tx, TaskStore.ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 100));
                    tx.commit();
                }
                idleLatencies.add((System.nanoTime() - before) / 1e6);
            }
            Latency idlePoll = Latency.of(idleLatencies);

            // 3. SINGULAR_BY_IDENTIFIER claim + complete throughput (4 workers, 5,000 identifiers).
            // These new tasks get ids > ROWS, advancing task_id_seq past the historical partitions.
            insertReadyTasks(pool, topic, CLAIM_TASKS, 5_000);
            execute(pool, "ANALYZE pgtasks.queue");
            DrainMetrics drained = drainSingular(store, topic, node, CLAIM_TASKS);
            log("  SINGULAR_BY_IDENTIFIER: %,.0f tasks/s (claim p50=%.2fms p99=%.2fms, complete p50=%.2fms p99=%.2fms)",
                drained.tasksPerSecond(), drained.claim().p50(), drained.claim().p99(), drained.complete().p50(), drained.complete().p99());

            // 4. Retention cleanup: unpartitioned batched DELETE vs. partitioned evacuate + DETACH CONCURRENTLY + DROP.
            long cleanupStart = System.nanoTime();
            long removedOrDropped;
            long archivedRows = 0L;
            if (partitioned) {
                PartitionedHistory.MaintenanceReport report = PartitionedHistory.maintain(pool,
                    PartitionedHistory.MaintenanceOptions.defaults()
                        .withPartitionStride(stride)
                        .withPartitionsAhead(2)
                        .withEvacuateToArchive(true));
                removedOrDropped = report.dropped();
                archivedRows = report.archivedRows();
                assertThat(report.dropped()).as("expired partitions dropped").isGreaterThanOrEqualTo(partitionCount - 1);
                assertThat(queryLong(pool, "SELECT count(*) FROM pgtasks.task_archive WHERE outcome = 'failed'"))
                    .as("failed rows preserved in task_archive").isGreaterThan(0);
            } else {
                Instant cutoff = Instant.now().minus(Duration.ofDays(30));
                long deletedTotal = 0L;
                int deleted;
                do {
                    try (StoreTransaction tx = store.begin()) {
                        deleted = store.purge(tx, topic, Outcome.SUCCEEDED, cutoff, 1_000);
                        tx.commit();
                    }
                    deletedTotal += deleted;
                } while (deleted == 1_000);
                removedOrDropped = deletedTotal;
                assertThat(queryLong(pool, "SELECT count(*) FROM pgtasks.task WHERE outcome = 'failed'"))
                    .as("failed rows preserved in task").isEqualTo(expectedFailed);
            }
            double cleanupMs = (System.nanoTime() - cleanupStart) / 1e6;
            long deadTuples = queryLong(pool,
                "SELECT coalesce(sum(n_dead_tup), 0) FROM pg_stat_user_tables WHERE schemaname = 'pgtasks' AND relname LIKE 'task%'");
            long bytesAfter = totalSchemaBytes(pool);
            log("  cleanup: %.1f ms, removed/dropped=%,d, archived=%,d, dead_tup=%,d, size_after=%,d MB",
                cleanupMs, removedOrDropped, archivedRows, deadTuples, bytesAfter / 1_000_000);

            return new LayoutResult(name, loadSeconds, bytesBefore, idlePoll, drained.tasksPerSecond(),
                drained.claim(), drained.complete(), cleanupMs, removedOrDropped, archivedRows, deadTuples, bytesAfter);
        } finally {
            executeAdmin(postgres, "DROP DATABASE " + db);
        }
    }

    private static long bulkLoad(DataSource pool, int topic, long totalRows) throws SQLException {
        long remaining = totalRows;
        long offset = 0;
        long failedCount = 0;
        while (remaining > 0) {
            long batch = Math.min(remaining, CHUNK_SIZE);
            execute(pool, """
                INSERT INTO pgtasks.task (topic_id, id, identifier, payload, created_at, outcome, attempts, completed_at, error)
                SELECT %d, nextval('pgtasks.task_id_seq'), 'h' || ((%d + g) %% 200000), repeat('x', 120),
                       now() - interval '60 days' - make_interval(secs => %d - (%d + g)),
                       CASE WHEN (%d + g) %% %d = 0 THEN 'failed'::pgtasks.task_outcome ELSE 'succeeded'::pgtasks.task_outcome END,
                       1,
                       now() - interval '60 days' - make_interval(secs => %d - (%d + g)),
                       CASE WHEN (%d + g) %% %d = 0 THEN '{"type":"boom","message":"expired failure"}'::jsonb END
                FROM generate_series(1, %d) g
                """.formatted(topic, offset, totalRows, offset, offset, FAILED_EVERY, totalRows, offset, offset, FAILED_EVERY, batch));
            for (long g = 1; g <= batch; g++) {
                if ((offset + g) % FAILED_EVERY == 0) {
                    failedCount++;
                }
            }
            offset += batch;
            remaining -= batch;
        }
        return failedCount;
    }

    private static void insertReadyTasks(DataSource pool, int topic, int rows, int identifiers) throws SQLException {
        execute(pool, """
            WITH stored AS (
                INSERT INTO pgtasks.task (topic_id, id, identifier, payload)
                SELECT %d, nextval('pgtasks.task_id_seq'), 's' || (g %% %d), repeat('x', 120)
                FROM generate_series(1, %d) g
                ORDER BY g
                RETURNING id, identifier
            )
            INSERT INTO pgtasks.queue (task_id, topic_id, identifier, state)
            SELECT id, %d, identifier, 'ready' FROM stored
            """.formatted(topic, identifiers, rows, topic));
    }

    private record DrainMetrics(double tasksPerSecond, Latency claim, Latency complete) {
    }

    private static DrainMetrics drainSingular(PostgresTaskStore store, int topic, int node, int tasks) throws Exception {
        AtomicInteger completed = new AtomicInteger();
        List<Double> claimMs = Collections.synchronizedList(new ArrayList<>());
        List<Double> completeMs = Collections.synchronizedList(new ArrayList<>());
        long started = System.nanoTime();
        try (ExecutorService workers = Executors.newFixedThreadPool(WORKERS)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < WORKERS; w++) {
                futures.add(workers.submit(() -> {
                    while (completed.get() < tasks) {
                        long t0 = System.nanoTime();
                        TaskStore.Claim claim;
                        try (StoreTransaction tx = store.begin()) {
                            claim = store.claim(tx, TaskStore.ClaimRequest.of(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 100));
                            tx.commit();
                        }
                        claimMs.add((System.nanoTime() - t0) / 1e6);
                        if (claim.tasks().isEmpty()) {
                            Thread.sleep(1);
                            continue;
                        }
                        long t1 = System.nanoTime();
                        try (StoreTransaction tx = store.begin()) {
                            store.complete(tx, topic, node, claim.tasks().stream()
                                .map(each -> new TaskStore.Completion(each.id(), each.attempt(), each.claimedAt(),
                                    TaskStore.Resolution.Finished.of(Outcome.SUCCEEDED, null)))
                                .toList());
                            tx.commit();
                        }
                        completeMs.add((System.nanoTime() - t1) / 1e6);
                        completed.addAndGet(claim.tasks().size());
                    }
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                future.get();
            }
        }
        double seconds = (System.nanoTime() - started) / 1e9;
        return new DrainMetrics(tasks / seconds, Latency.of(claimMs), Latency.of(completeMs));
    }

    private static void writeReport(List<LayoutResult> results, long stride) throws Exception {
        StringBuilder md = new StringBuilder();
        md.append(String.format(Locale.ROOT,
            "# Partitioned history benchmark (%,d rows, stride %,d, %d claim tasks)%n%n", ROWS, stride, CLAIM_TASKS));
        md.append("| Layout | Load (s) | Size before (MB) | Idle poll p50 / p99 (ms) | SINGULAR tasks/s | Claim p50 / p99 (ms) "
            + "| Complete p50 / p99 (ms) | Retention cleanup (ms) | Archived rows | Dead tuples after | Size after (MB) |\n");
        md.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
        for (LayoutResult r : results) {
            md.append(String.format(Locale.ROOT,
                "| %s | %.2f | %,d | %.2f / %.2f | %,.0f | %.2f / %.2f | %.2f / %.2f | %,.1f | %,d | %,d | %,d |%n",
                r.layout(), r.loadSeconds(), r.bytesBeforeCleanup() / 1_000_000,
                r.idlePoll().p50(), r.idlePoll().p99(), r.singularTasksPerSecond(),
                r.claimLatency().p50(), r.claimLatency().p99(),
                r.completeLatency().p50(), r.completeLatency().p99(),
                r.cleanupMs(), r.archivedRows(), r.deadTuplesAfter(), r.bytesAfterCleanup() / 1_000_000));
        }
        Path target = Path.of("target");
        Files.createDirectories(target);
        Files.writeString(target.resolve("partitioned-benchmark-results.md"), md.toString());
        log("%n%s", md);
    }

    private static HikariDataSource pool(EmbeddedPostgres postgres, String db) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:postgresql://localhost:" + postgres.getPort() + "/" + db);
        config.setUsername("postgres");
        config.setMaximumPoolSize(WORKERS * 2 + 2);
        return new HikariDataSource(config);
    }

    private static void executeAdmin(EmbeddedPostgres postgres, String sql) throws SQLException {
        try (Connection connection = postgres.getPostgresDatabase().getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void execute(DataSource pool, String sql) throws SQLException {
        try (Connection connection = pool.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static void vacuumAnalyze(DataSource pool) throws SQLException {
        execute(pool, "VACUUM ANALYZE pgtasks.task");
        execute(pool, "VACUUM ANALYZE pgtasks.queue");
    }

    private static long totalSchemaBytes(DataSource pool) throws SQLException {
        return queryLong(pool, """
            SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'pgtasks' AND c.relkind = 'r'
            """);
    }

    private static long queryLong(DataSource pool, String sql) throws SQLException {
        try (Connection connection = pool.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void log(String format, Object... args) {
        System.out.printf(Locale.ROOT, format + "%n", args);
    }
}
