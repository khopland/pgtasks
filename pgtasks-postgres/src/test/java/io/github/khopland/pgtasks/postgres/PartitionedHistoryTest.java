package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionedHistoryTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresExtension.empty();

    @Test
    void install_creates_partitioned_schema_compatible_with_validate_and_migrate(PostgresDatabase database) throws SQLException {
        PartitionedHistory.Options options = PartitionedHistory.Options.defaults().withPartitionStride(100);
        TaskSchema.Status status = PartitionedHistory.install(database.dataSource(), options);

        assertThat(status.version()).isEqualTo(TaskSchema.VERSION);
        assertThat(PartitionedHistory.isPartitioned(database.dataSource())).isTrue();
        assertThat(PartitionedHistory.partitions(database.dataSource())).containsExactly(
            new PartitionedHistory.Partition("task_p_0", 0, 100),
            new PartitionedHistory.Partition("task_p_1", 100, 200),
            new PartitionedHistory.Partition("task_p_2", 200, 300)
        );
        assertThat(database.count("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'pgtasks' AND table_name = 'task_archive'"))
            .isOne();

        // Both VALIDATE and MIGRATE modes work seamlessly against the partitioned schema.
        new PostgresTaskStore(database.dataSource(), SchemaMode.VALIDATE).prepare();
        new PostgresTaskStore(database.dataSource(), SchemaMode.MIGRATE).prepare();

        // Re-running install is idempotent.
        TaskSchema.Status again = PartitionedHistory.install(database.dataSource(), options);
        assertThat(again.version()).isEqualTo(TaskSchema.VERSION);
        assertThat(PartitionedHistory.partitions(database.dataSource())).hasSize(3);
    }

    @Test
    void install_on_transactional_connection_commits_cleanly(PostgresDatabase database) throws SQLException {
        try (Connection connection = database.dataSource().getConnection()) {
            connection.setAutoCommit(false);
            TaskSchema.Status status = PartitionedHistory.install(connection,
                PartitionedHistory.Options.defaults().withPartitionStride(50).withInitialPartitions(2));
            assertThat(status.version()).isEqualTo(TaskSchema.VERSION);
            assertThat(connection.getAutoCommit()).as("caller's transaction left open to commit").isFalse();
            connection.commit();
        }

        assertThat(PartitionedHistory.isPartitioned(database.dataSource())).isTrue();
        assertThat(PartitionedHistory.partitions(database.dataSource())).containsExactly(
            new PartitionedHistory.Partition("task_p_0", 0, 50),
            new PartitionedHistory.Partition("task_p_1", 50, 100)
        );
        new PostgresTaskStore(database.dataSource(), SchemaMode.MIGRATE).prepare();
    }

    @Test
    void install_refuses_existing_unpartitioned_schema(PostgresDatabase database) throws SQLException {
        TaskSchema.migrate(database.dataSource());
        assertThat(PartitionedHistory.isPartitioned(database.dataSource())).isFalse();

        assertThatThrownBy(() -> PartitionedHistory.install(database.dataSource()))
            .isInstanceOf(TaskSchemaException.class)
            .hasMessageContaining("not partitioned");
    }

    @Test
    void maintain_is_a_noop_on_unpartitioned_schema(PostgresDatabase database) throws SQLException {
        TaskSchema.migrate(database.dataSource());

        PartitionedHistory.MaintenanceReport report = PartitionedHistory.maintain(database.dataSource());

        assertThat(report).isEqualTo(new PartitionedHistory.MaintenanceReport(0, 0, 0L, List.of()));
        assertThat(PartitionedHistory.partitions(database.dataSource())).isEmpty();
    }

    @Test
    void works_in_custom_schema_without_touching_default_schema(PostgresDatabase database) throws SQLException {
        String custom = "billing_tasks";
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withSchema(custom).withPartitionStride(10).withInitialPartitions(2));

        assertThat(database.count("SELECT count(*) FROM pg_namespace WHERE nspname = 'pgtasks'")).isZero();
        assertThat(PartitionedHistory.isPartitioned(database.dataSource(), custom)).isTrue();

        PostgresTaskStore store = new PostgresTaskStore(database.dataSource(), SchemaMode.VALIDATE, custom);
        store.prepare();
        int topic;
        int node;
        try (StoreTransaction tx = store.begin()) {
            topic = store.createTopic(tx, "invoices");
            node = store.registerNode(tx, "node-1", "1.0");
            store.setRetention(tx, topic, Map.of(Outcome.SUCCEEDED, Period.ofDays(7)));
            store.push(tx, topic, Insertion.APPEND, List.of(StoreFixture.many("inv", 12)));
            tx.commit();
        }
        try (StoreTransaction tx = store.begin()) {
            TaskStore.Claim claim = store.claim(tx, TaskStore.ClaimRequest.of(topic, node, Ordering.FIFO, 12));
            store.complete(tx, topic, node, claim.tasks().stream()
                .map(t -> StoreFixture.completion(t, StoreFixture.succeeded())).toList());
            tx.commit();
        }
        database.execute("UPDATE " + custom + ".task SET completed_at = now() - interval '30 days'");

        PartitionedHistory.MaintenanceReport report = PartitionedHistory.maintain(store,
            PartitionedHistory.MaintenanceOptions.defaults().withPartitionStride(10).withPartitionsAhead(2));

        assertThat(report.created()).isEqualTo(2);
        assertThat(report.dropped()).isEqualTo(1);
        assertThat(PartitionedHistory.partitions(database.dataSource(), custom))
            .extracting(PartitionedHistory.Partition::name)
            .doesNotContain("task_p_0")
            .contains("task_p_1", "task_p_2", "task_p_3");
    }

    @Test
    void full_crud_lifecycle_and_task_view_span_partition_boundaries(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(10).withInitialPartitions(4));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("orders");
        int node = fixture.node("worker-1");

        // Push 25 tasks: ids 1..9 in task_p_0, 10..19 in task_p_1, 20..25 in task_p_2.
        var pushed = fixture.push(topic, Insertion.APPEND, StoreFixture.many("ord", 25));
        assertThat(pushed).hasSize(25);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_p_0")).isEqualTo(9);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_p_1")).isEqualTo(10);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_p_2")).isEqualTo(6);

        // Claim 15, complete 12 succeeded, dead-letter 3.
        var claimed = fixture.claim(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 15);
        assertThat(claimed).hasSize(15);
        fixture.inTransaction(tx -> {
            List<TaskStore.Completion> completions = new ArrayList<>();
            for (int i = 0; i < claimed.size(); i++) {
                var task = claimed.get(i);
                completions.add(i < 12
                    ? StoreFixture.completion(task, TaskStore.Resolution.Finished.of(Outcome.SUCCEEDED, "ok-" + i))
                    : StoreFixture.completion(task, TaskStore.Resolution.Waiting.of(
                        TaskStore.WaitState.DEAD_LETTER, null, true, "{\"type\":\"boom\",\"message\":\"failed\"}")));
            }
            fixture.store().complete(tx, topic, node, completions);
            return null;
        });

        // Revive one dead letter, discard the other two, cancel 5 ready tasks.
        long reviveId = claimed.get(12).id();
        long discardFirst = claimed.get(13).id();
        long discardSecond = claimed.get(14).id();
        fixture.inTransaction(tx -> {
            assertThat(fixture.store().revive(tx, topic, TaskQuery.ids(List.of(reviveId)), 10)).containsExactly(reviveId);
            assertThat(fixture.store().discard(tx, topic, TaskQuery.ids(List.of(discardFirst, discardSecond)), 10))
                .containsExactly(discardFirst, discardSecond);
            assertThat(fixture.store().cancel(tx, topic, TaskQuery.ALL, 5)).hasSize(5);
            return null;
        });

        // Verify find() and task_view work across all partitions.
        var found = fixture.inTransaction(tx -> fixture.store().find(tx, claimed.getFirst().id()));
        assertThat(found).isPresent();
        assertThat(found.get().output()).isEqualTo("ok-0");
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_view WHERE topic = 'orders'")).isEqualTo(25);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_view WHERE state = 'succeeded'")).isEqualTo(12);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_view WHERE state = 'failed'")).isEqualTo(2);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_view WHERE state = 'cancelled'")).isEqualTo(5);
    }

    @Test
    void precreates_upcoming_partitions_and_rolls_over_seamlessly(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(50).withInitialPartitions(2));
        PartitionedHistory.MaintenanceOptions options = PartitionedHistory.MaintenanceOptions.defaults()
            .withPartitionStride(50)
            .withPartitionsAhead(2);

        // Initially 2 partitions ([0,50), [50,100)); ahead=2 requires [100,150).
        PartitionedHistory.MaintenanceReport first = PartitionedHistory.maintain(database.dataSource(), options);
        assertThat(first.created()).isEqualTo(1);
        assertThat(PartitionedHistory.partitions(database.dataSource())).containsExactly(
            new PartitionedHistory.Partition("task_p_0", 0, 50),
            new PartitionedHistory.Partition("task_p_1", 50, 100),
            new PartitionedHistory.Partition("task_p_2", 100, 150)
        );

        // Idempotent when called again without sequence advancing.
        assertThat(PartitionedHistory.maintain(database.dataSource(), options).created()).isZero();

        // Advance sequence past 50 into [50,100): maintenance creates [150,200).
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("events");
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("ev", 60));

        PartitionedHistory.MaintenanceReport second = PartitionedHistory.maintain(database.dataSource(), options);
        assertThat(second.created()).isEqualTo(1);
        assertThat(PartitionedHistory.partitions(database.dataSource()))
            .extracting(PartitionedHistory.Partition::name)
            .containsExactly("task_p_0", "task_p_1", "task_p_2", "task_p_3");

        // Roll over into [100,150) seamlessly.
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("ev2", 60));
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_p_2")).isGreaterThan(0);
    }

    @Test
    void refuses_to_drop_partition_with_queued_or_dead_lettered_tasks(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(20).withInitialPartitions(3));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("work");
        int node = fixture.node("n1");
        fixture.inTransaction(tx -> {
            fixture.store().setRetention(tx, topic, Map.of(Outcome.SUCCEEDED, Period.ofDays(1)));
            return null;
        });

        // Push 25 tasks: ids 1..19 in task_p_0, ids 20..25 in task_p_1 (so task_p_0 is closed).
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("w", 25));

        // Ready tasks still in queue for task_p_0 -> must skip!
        PartitionedHistory.MaintenanceOptions options = PartitionedHistory.MaintenanceOptions.defaults()
            .withPartitionStride(20)
            .withPartitionsAhead(2);
        PartitionedHistory.MaintenanceReport withReady = PartitionedHistory.maintain(database.dataSource(), options);
        assertThat(withReady.dropped()).isZero();
        assertThat(withReady.skippedPartitions()).containsExactly("task_p_0");

        // Complete 18 of 19 tasks in task_p_0 as expired succeeded, dead-letter the 19th.
        var claimed = fixture.claim(topic, node, Ordering.FIFO, 19);
        fixture.inTransaction(tx -> {
            List<TaskStore.Completion> completions = new ArrayList<>();
            for (int i = 0; i < claimed.size(); i++) {
                completions.add(i < 18
                    ? StoreFixture.completion(claimed.get(i), StoreFixture.succeeded())
                    : StoreFixture.completion(claimed.get(i), TaskStore.Resolution.Waiting.of(
                        TaskStore.WaitState.DEAD_LETTER, null, true, "{\"type\":\"err\"}")));
            }
            fixture.store().complete(tx, topic, node, completions);
            return null;
        });
        database.execute("UPDATE pgtasks.task SET completed_at = now() - interval '10 days' WHERE outcome IS NOT NULL");

        // Dead letter in queue still blocks dropping task_p_0.
        PartitionedHistory.MaintenanceReport withDeadLetter = PartitionedHistory.maintain(database.dataSource(), options);
        assertThat(withDeadLetter.dropped()).isZero();
        assertThat(withDeadLetter.skippedPartitions()).containsExactly("task_p_0");
    }

    @Test
    void refuses_to_drop_partition_with_unexpired_tasks_and_drops_once_expired(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(20).withInitialPartitions(3));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("jobs");
        int node = fixture.node("n1");
        fixture.inTransaction(tx -> {
            fixture.store().setRetention(tx, topic, Map.of(Outcome.SUCCEEDED, Period.ofDays(30)));
            return null;
        });

        fixture.push(topic, Insertion.APPEND, StoreFixture.many("j", 25));
        var claimed = fixture.claim(topic, node, Ordering.FIFO, 25);
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node, claimed.stream()
                .map(t -> StoreFixture.completion(t, StoreFixture.succeeded())).toList());
            return null;
        });

        // Completed 10 days ago, retention is 30 days -> must skip task_p_0.
        database.execute("UPDATE pgtasks.task SET completed_at = now() - interval '10 days'");
        PartitionedHistory.MaintenanceOptions options = PartitionedHistory.MaintenanceOptions.defaults()
            .withPartitionStride(20)
            .withPartitionsAhead(2);
        PartitionedHistory.MaintenanceReport unexpired = PartitionedHistory.maintain(database.dataSource(), options);
        assertThat(unexpired.dropped()).isZero();
        assertThat(unexpired.skippedPartitions()).containsExactly("task_p_0");

        // Evaluate 35 days in the future -> task_p_0 is now expired and drops cleanly.
        PartitionedHistory.MaintenanceReport expired = PartitionedHistory.maintain(database.dataSource(), options,
            Instant.now().plus(Duration.ofDays(35)));
        assertThat(expired.dropped()).isEqualTo(1);
        assertThat(expired.skippedPartitions()).isEmpty();
        assertThat(database.count("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'pgtasks' AND c.relname = 'task_p_0'"))
            .isZero();
    }

    @Test
    void refuses_to_drop_partition_with_retain_forever_rows_when_evacuation_is_disabled(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(20).withInitialPartitions(3));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("payments");
        int node = fixture.node("n1");
        fixture.inTransaction(tx -> {
            // Only SUCCEEDED has finite retention; FAILED is retainForever.
            fixture.store().setRetention(tx, topic, Map.of(Outcome.SUCCEEDED, Period.ofDays(7)));
            return null;
        });

        fixture.push(topic, Insertion.APPEND, StoreFixture.many("p", 25));
        var claimed = fixture.claim(topic, node, Ordering.FIFO, 19);
        fixture.inTransaction(tx -> {
            List<TaskStore.Completion> completions = new ArrayList<>();
            for (int i = 0; i < claimed.size(); i++) {
                completions.add(i < 17
                    ? StoreFixture.completion(claimed.get(i), StoreFixture.succeeded())
                    : StoreFixture.completion(claimed.get(i), TaskStore.Resolution.Waiting.of(
                        TaskStore.WaitState.DEAD_LETTER, null, true, "{\"type\":\"declined\"}")));
            }
            fixture.store().complete(tx, topic, node, completions);
            fixture.store().discard(tx, topic, TaskQuery.ALL, 10);
            return null;
        });
        database.execute("UPDATE pgtasks.task SET completed_at = now() - interval '60 days' WHERE outcome IS NOT NULL");

        PartitionedHistory.MaintenanceOptions noEvacuate = PartitionedHistory.MaintenanceOptions.defaults()
            .withPartitionStride(20)
            .withPartitionsAhead(2)
            .withEvacuateToArchive(false);
        PartitionedHistory.MaintenanceReport report = PartitionedHistory.maintain(database.dataSource(), noEvacuate);

        assertThat(report.dropped()).isZero();
        assertThat(report.archivedRows()).isZero();
        assertThat(report.skippedPartitions()).containsExactly("task_p_0");
        assertThat(database.count("SELECT count(*) FROM pgtasks.task WHERE outcome = 'failed'")).isEqualTo(2);
    }

    @Test
    void evacuates_retain_forever_and_archive_topics_idempotently_before_detach_and_drop(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(20).withInitialPartitions(3));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int ephemeral = fixture.topic("ephemeral");
        int audited = fixture.topic("audited");
        int node = fixture.node("n1");
        fixture.inTransaction(tx -> {
            // Both topics expire SUCCEEDED after 7 days; FAILED is retainForever.
            fixture.store().setRetention(tx, ephemeral, Map.of(Outcome.SUCCEEDED, Period.ofDays(7)));
            fixture.store().setRetention(tx, audited, Map.of(Outcome.SUCCEEDED, Period.ofDays(7)));
            return null;
        });

        // Push 10 ephemeral + 9 audited into task_p_0 (ids 1..19), then 5 into task_p_1 (ids 20..24).
        fixture.push(ephemeral, Insertion.APPEND, StoreFixture.many("eph", 10));
        fixture.push(audited, Insertion.APPEND, StoreFixture.many("aud", 9));
        fixture.push(ephemeral, Insertion.APPEND, StoreFixture.many("next", 5));

        // Finish all 10 ephemeral in task_p_0: 8 succeeded + 2 failed (discarded dead letters).
        var ephClaimed = fixture.claim(ephemeral, node, Ordering.FIFO, 10);
        fixture.inTransaction(tx -> {
            List<TaskStore.Completion> completions = new ArrayList<>();
            for (int i = 0; i < ephClaimed.size(); i++) {
                completions.add(i < 8
                    ? StoreFixture.completion(ephClaimed.get(i), TaskStore.Resolution.Finished.of(Outcome.SUCCEEDED, "eph-ok"))
                    : StoreFixture.completion(ephClaimed.get(i), TaskStore.Resolution.Waiting.of(
                        TaskStore.WaitState.DEAD_LETTER, null, true, "{\"type\":\"fatal\",\"message\":\"bad\"}")));
            }
            fixture.store().complete(tx, ephemeral, node, completions);
            fixture.store().discard(tx, ephemeral, TaskQuery.ALL, 10);
            return null;
        });

        // Finish all 9 audited tasks in task_p_0 as succeeded.
        var audClaimed = fixture.claim(audited, node, Ordering.FIFO, 9);
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, audited, node, audClaimed.stream()
                .map(t -> StoreFixture.completion(t, TaskStore.Resolution.Finished.of(Outcome.SUCCEEDED, "aud-ok"))).toList());
            return null;
        });
        database.execute("UPDATE pgtasks.task SET completed_at = now() - interval '30 days' WHERE outcome IS NOT NULL");

        // Pre-seed one of the audited rows into task_archive to simulate retry after a crash before detach.
        long preSeededId = audClaimed.getFirst().id();
        database.execute("""
            INSERT INTO pgtasks.task_archive (
                id, topic_id, topic_name, identifier, reference, payload, payload_type,
                parent_id, root_id, headers, created_at, outcome, previous_outcome,
                output, error, attempts, completed_at
            )
            SELECT t.id, t.topic_id, 'audited', t.identifier, t.reference, t.payload, t.payload_type,
                   t.parent_id, t.root_id, t.headers, t.created_at, t.outcome, t.previous_outcome,
                   t.output, t.error, t.attempts, t.completed_at
            FROM pgtasks.task_p_0 t WHERE t.id = %d
            """.formatted(preSeededId));

        PartitionedHistory.MaintenanceOptions options = PartitionedHistory.MaintenanceOptions.defaults()
            .withPartitionStride(20)
            .withPartitionsAhead(2)
            .withEvacuateToArchive(true)
            .withArchiveTopics("audited");
        PartitionedHistory.MaintenanceReport report = PartitionedHistory.maintain(database.dataSource(), options);

        assertThat(report.dropped()).isEqualTo(1);
        assertThat(report.skippedPartitions()).isEmpty();
        // 2 ephemeral failed + 8 newly inserted audited (1 was already pre-seeded -> ON CONFLICT DO NOTHING).
        assertThat(report.archivedRows()).isEqualTo(10);
        assertThat(PartitionedHistory.partitions(database.dataSource()))
            .extracting(PartitionedHistory.Partition::name)
            .doesNotContain("task_p_0");

        // All 11 preserved rows (2 ephemeral failed + 9 audited succeeded) are intact in task_archive; 8 ephemeral succeeded are gone.
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive")).isEqualTo(11);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive WHERE topic_name = 'ephemeral' AND outcome = 'failed'")).isEqualTo(2);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive WHERE topic_name = 'audited' AND outcome = 'succeeded' AND output = 'aud-ok'"))
            .isEqualTo(9);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task WHERE id < 20")).isZero();
    }

    @Test
    void incoming_fk_from_queue_interferes_with_detach_concurrently_on_postgres_17(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(10).withInitialPartitions(2));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("fk_check");
        int node = fixture.node("n1");
        // Finish all tasks in task_p_0, leave tasks in task_p_1 queued.
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("k", 12));
        var claimed = fixture.claim(topic, node, Ordering.FIFO, 9);
        fixture.inTransaction(tx -> {
            fixture.store().complete(tx, topic, node, claimed.stream()
                .map(t -> StoreFixture.completion(t, StoreFixture.succeeded())).toList());
            return null;
        });

        // Adding queue.task_id REFERENCES task(id) forces Postgres 17 DETACH CONCURRENTLY to lock queue
        // (blocking behind any concurrent transaction writing to queue, such as a push/claim on task_p_1).
        database.execute("ALTER TABLE pgtasks.queue ADD CONSTRAINT queue_task_fk FOREIGN KEY (task_id) REFERENCES pgtasks.task (id)");
        try (Connection writer = database.dataSource().getConnection();
             Connection detacher = database.dataSource().getConnection()) {
            writer.setAutoCommit(false);
            try (var stmt = writer.createStatement()) {
                stmt.execute("UPDATE pgtasks.queue SET priority = priority + 1 WHERE task_id >= 10");
            }
            try (var stmt = detacher.createStatement()) {
                stmt.execute("SET lock_timeout = '300ms'");
                assertThatThrownBy(() -> stmt.execute("ALTER TABLE pgtasks.task DETACH PARTITION pgtasks.task_p_0 CONCURRENTLY"))
                    .isInstanceOf(SQLException.class)
                    .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isEqualTo("55P03"));
            } finally {
                writer.rollback();
            }
        }
    }

    @Test
    void emptied_partition_statistics_are_repaired_and_claims_stay_fast(PostgresDatabase database) throws SQLException {
        PartitionedHistory.install(database.dataSource(),
            PartitionedHistory.Options.defaults().withPartitionStride(50_000).withInitialPartitions(2));
        PostgresStoreFixture fixture = new PostgresStoreFixture(database);
        int topic = fixture.topic("perf");
        int node = fixture.node("n1");

        // Fill task_p_0, delete its rows, analyze while empty so reltuples=0 and relpages>0.
        fixture.push(topic, Insertion.APPEND, StoreFixture.many("warm", 5_000));
        database.execute("DELETE FROM pgtasks.queue");
        database.execute("DELETE FROM pgtasks.task");
        database.execute("ANALYZE pgtasks.queue");
        database.execute("ANALYZE pgtasks.task");
        assertThat(database.count("SELECT reltuples::bigint FROM pg_class WHERE oid = 'pgtasks.task_p_0'::regclass")).isZero();
        assertThat(database.count("SELECT relpages::bigint FROM pg_class WHERE oid = 'pgtasks.task_p_0'::regclass")).isPositive();

        // Snapshot while task_p_0 is genuinely empty must NOT trigger an analyze.
        PostgresTaskStore store = new PostgresTaskStore(database.dataSource(), SchemaMode.VALIDATE);
        long analyzesBefore = database.count("SELECT analyze_count FROM pg_stat_user_tables WHERE relid = 'pgtasks.task_p_0'::regclass");
        try (StoreTransaction tx = store.begin()) {
            store.snapshotCounts(tx);
            tx.commit();
        }
        assertThat(database.count("SELECT analyze_count FROM pg_stat_user_tables WHERE relid = 'pgtasks.task_p_0'::regclass"))
            .isEqualTo(analyzesBefore);

        // Now insert tasks into task_p_0: snapshotCounts must detect and repair task_p_0's statistics.
        TaskStore.NewTask[] burst = new TaskStore.NewTask[5_000];
        for (int i = 0; i < burst.length; i++) {
            burst[i] = StoreFixture.task("id-" + (i % 1_000));
        }
        fixture.push(topic, Insertion.APPEND, burst);
        try (StoreTransaction tx = store.begin()) {
            store.snapshotCounts(tx);
            tx.commit();
        }
        assertThat(database.count("SELECT reltuples::bigint FROM pg_class WHERE oid = 'pgtasks.task_p_0'::regclass"))
            .isGreaterThan(4_000);

        // Drain the burst under SINGULAR_BY_IDENTIFIER on the empty-analyzed queue and partitioned task table.
        long started = System.nanoTime();
        int claimed = 0;
        while (claimed < burst.length) {
            var tasks = fixture.claim(topic, node, Ordering.SINGULAR_BY_IDENTIFIER, 100);
            fixture.inTransaction(tx -> {
                fixture.store().complete(tx, topic, node, tasks.stream()
                    .map(t -> StoreFixture.completion(t, StoreFixture.succeeded())).toList());
                return null;
            });
            claimed += tasks.size();
        }
        assertThat(Duration.ofNanos(System.nanoTime() - started))
            .as("draining 5,000 tasks on partitioned task table")
            .isLessThan(Duration.ofSeconds(8));
    }
}
