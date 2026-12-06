package io.github.khopland.pgtasks.postgres;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskSearch;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;
import io.github.khopland.pgtasks.test.tck.StoreFixture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * First-class opt-in {@code PARTITION BY RANGE (completed_at)} history on {@code pgtasks.task}:
 * provisioning, partition pre-creation, O(1) drop via {@code DETACH PARTITION CONCURRENTLY},
 * archive evacuation for forever/archive rows, and zero pinning by unfinished queue tasks.
 */
class PartitionedHistoryTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresExtension.empty();

    private static final String CHILD_COUNT = """
        SELECT count(*)
        FROM pg_inherits i
        JOIN pg_class parent ON parent.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = parent.relnamespace
        WHERE n.nspname = 'pgtasks' AND parent.relname = 'task'
        """;

    @Test
    void provisions_partitioned_task_table_with_upcoming_partitions_and_refuses_unpartitioned_existing_schema(PostgresDatabase database) throws SQLException {
        PostgresHistory history = PostgresHistory.partitioned()
            .withPartitionDuration(Duration.ofHours(1))
            .withPartitionsAhead(4);
        TaskSchema.migrate(database.dataSource(), TaskSchema.DEFAULT_SCHEMA, history);

        assertThat(database.rows("SELECT relkind::text FROM pg_class WHERE oid = 'pgtasks.task'::regclass"))
            .extracting(row -> row.getFirst())
            .containsExactly("p");
        // previous + current + 4 ahead = 6 partitions
        assertThat(database.count(CHILD_COUNT)).isEqualTo(6L);
        assertThat(database.count("SELECT count(*) FROM information_schema.tables WHERE table_schema = 'pgtasks' AND table_name = 'task_archive'"))
            .isOne();
        assertThat(TaskSchema.validate(database.dataSource()).version()).isEqualTo(TaskSchema.VERSION);

        // Idempotent re-migrate
        assertThat(TaskSchema.migrate(database.dataSource(), TaskSchema.DEFAULT_SCHEMA, history).applied()).isEmpty();
    }

    @Test
    void refuses_partitioned_mode_on_existing_unpartitioned_schema(PostgresDatabase database) throws SQLException {
        TaskSchema.migrate(database.dataSource());

        assertThatThrownBy(() -> TaskSchema.migrate(database.dataSource(), TaskSchema.DEFAULT_SCHEMA, PostgresHistory.partitioned()))
            .isInstanceOf(TaskSchemaException.class)
            .hasMessageContaining("unpartitioned");
    }

    @Test
    void drops_expired_partitions_and_evacuates_forever_and_archive_topic_rows(PostgresDatabase database) throws Exception {
        PostgresHistory history = PostgresHistory.partitioned()
            .withPartitionDuration(Duration.ofHours(1))
            .withPartitionsAhead(2)
            .withEvacuateToArchive(true)
            .withArchiveTopics("audit");
        TaskSchema.migrate(database.dataSource(), TaskSchema.DEFAULT_SCHEMA, history);
        PostgresStoreFixture fixture = new PostgresStoreFixture(database, database.dataSource(), TaskSchema.DEFAULT_SCHEMA, history);
        fixture.store().prepare();

        int regular = fixture.topic("regular");
        int audit = fixture.topic("audit");
        int node = fixture.node("node-a");
        fixture.inTransaction(tx -> {
            fixture.store().setRetention(tx, regular, Map.of(
                Outcome.SUCCEEDED, Retention.of(Duration.ofHours(1)),
                Outcome.FAILED, Retention.forever()));
            fixture.store().setRetention(tx, audit, Map.of(
                Outcome.SUCCEEDED, Retention.of(Duration.ofHours(1))));
            return null;
        });

        // Push & complete: one regular succeeded (expires), one regular dead-lettered then discarded (failed -> forever),
        // one audit succeeded (archive topic -> evacuated), plus one unfinished dead-letter staying in queue (must NOT pin partition!).
        long regOk = fixture.push(regular, "reg-ok");
        fixture.complete(regular, node, fixture.claim(regular, node).getFirst(), StoreFixture.succeeded());

        long regFail = fixture.push(regular, "reg-fail");
        fixture.complete(regular, node, fixture.claim(regular, node).getFirst(), StoreFixture.deadLetter());
        fixture.inTransaction(tx -> fixture.store().discard(tx, regular, TaskQuery.ids(java.util.List.of(regFail)), 10));

        long auditOk = fixture.push(audit, "audit-ok");
        fixture.complete(audit, node, fixture.claim(audit, node).getFirst(), StoreFixture.succeeded());

        long stuckDeadLetter = fixture.push(regular, "stuck-dl");
        fixture.complete(regular, node, fixture.claim(regular, node).getFirst(), StoreFixture.deadLetter());

        // Move time forward 3 hours: the original partition is closed and past the 1h finite retention.
        Instant futureNow = fixture.store().clock().instant().plus(Duration.ofHours(3));
        TaskStore.MaintenanceReport report = fixture.store().maintainHistory(futureNow, Duration.ofSeconds(30), () -> true);

        assertThat(report.completedWithinBudget()).isTrue();
        assertThat(report.partitionsDropped()).isGreaterThanOrEqualTo(1);
        assertThat(report.archivedRows()).isEqualTo(2L);

        // Expired regular success is gone from task and not in archive.
        assertThat(fixture.view(regOk)).isEmpty();
        // Forever failed row and audit topic row were evacuated to task_archive before partition drop,
        // and remain visible through TaskStore.find().
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive WHERE id = ?", regFail)).isOne();
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_archive WHERE id = ?", auditOk)).isOne();
        assertThat(fixture.view(regFail)).isPresent().get().satisfies(v -> {
            assertThat(v.finished()).isTrue();
            assertThat(v.state()).isEqualTo("failed");
            assertThat(v.identifier()).isEqualTo("reg-fail");
        });
        assertThat(fixture.view(auditOk)).isPresent().get().satisfies(v -> {
            assertThat(v.finished()).isTrue();
            assertThat(v.state()).isEqualTo("succeeded");
            assertThat(v.identifier()).isEqualTo("audit-ok");
        });
        // Unfinished dead letter stayed in queue and did NOT prevent dropping the old history partition.
        assertThat(fixture.view(stuckDeadLetter)).isPresent();
        assertThat(fixture.view(stuckDeadLetter).orElseThrow().state()).isEqualTo("dead_letter");

        // Recreate the current wall-clock partition (dropped by the simulated +3h pass above), then push a fresh
        // regular failure into the active partition so finished() merges pgtasks.task + pgtasks.task_archive.
        fixture.store().maintainHistory(fixture.store().clock().instant(), Duration.ofSeconds(30), () -> true);
        long recentRegFail = fixture.push(regular, "reg-fail-recent");
        fixture.complete(regular, node, fixture.claim(regular, node).getFirst(), StoreFixture.deadLetter());
        fixture.inTransaction(tx -> fixture.store().discard(tx, regular, TaskQuery.ids(List.of(recentRegFail)), 10));

        // Newest-first (default) returns active-partition row before archived row, and keyset cursor crosses into archive.
        List<TaskView> regNewest = fixture.inTransaction(tx -> fixture.store().finished(tx, regular, FinishedQuery.ALL, 10));
        assertThat(regNewest).extracting(TaskView::id).containsExactly(recentRegFail, regFail);
        List<TaskView> regPage1 = fixture.inTransaction(tx -> fixture.store().finished(tx, regular, FinishedQuery.ALL, 1));
        assertThat(regPage1).extracting(TaskView::id).containsExactly(recentRegFail);
        List<TaskView> regPage2 = fixture.inTransaction(tx -> fixture.store().finished(tx, regular, FinishedQuery.ALL.after(regPage1.getFirst()), 1));
        assertThat(regPage2).extracting(TaskView::id).containsExactly(regFail);

        // Oldest-first returns archived row first, then active-partition row.
        List<TaskView> regOldest = fixture.inTransaction(tx -> fixture.store().finished(tx, regular, FinishedQuery.ALL.oldestFirst(), 10));
        assertThat(regOldest).extracting(TaskView::id).containsExactly(regFail, recentRegFail);
        List<TaskView> regSucceeded = fixture.inTransaction(tx ->
            fixture.store().finished(tx, regular, FinishedQuery.ALL.inOutcomes(Outcome.SUCCEEDED), 10));
        assertThat(regSucceeded).as("expired success is gone from both").isEmpty();
        List<TaskView> auditHistory = fixture.inTransaction(tx -> fixture.store().finished(tx, audit, FinishedQuery.ALL, 10));
        assertThat(auditHistory).extracting(TaskView::id).containsExactly(auditOk);

        // A second node configured with default (unpartitioned) PostgresHistory — e.g. an admin, dashboard or
        // producer-only node — still sees archived rows through find(), flow(), finished(), deleteTopic(), purgeAll()
        // and pgtasks.task_view, because task_archive is schema-owned rather than gated on local node config.
        PostgresTaskStore reader = new PostgresTaskStore(database.dataSource(), io.github.khopland.pgtasks.SchemaMode.VALIDATE);
        reader.prepare();
        try (var tx = reader.begin()) {
            assertThat(reader.find(tx, regFail)).isPresent().get().extracting(TaskView::identifier).isEqualTo("reg-fail");
            assertThat(reader.find(tx, auditOk)).isPresent().get().extracting(TaskView::identifier).isEqualTo("audit-ok");
            assertThat(reader.flow(tx, regFail, 10)).extracting(TaskView::id).containsExactly(regFail);
            assertThat(reader.search(tx, TaskSearch.byIdentifier("reg-fail"), 10)).as("a search reads the archive too")
                .extracting(TaskView::id).containsExactly(regFail);
            assertThat(reader.search(tx, TaskSearch.byIdentifier("reg-fail-recent"), 10)).as("and the partitioned history")
                .extracting(TaskView::id).containsExactly(recentRegFail);
            assertThat(reader.finished(tx, regular, FinishedQuery.ALL, 10)).extracting(TaskView::id)
                .containsExactly(recentRegFail, regFail);
            assertThat(reader.deleteTopic(tx, audit)).as("default-config node refuses to delete topic with archived rows").isFalse();
            tx.commit();
        }
        assertThat(database.rows("SELECT id FROM pgtasks.task_view WHERE id IN (?, ?) ORDER BY id", regFail, recentRegFail))
            .extracting(row -> ((Number) row.getFirst()).longValue())
            .containsExactly(regFail, recentRegFail);

        // Deleting a topic fails cleanly while rows still live in task_archive, then succeeds after purgeAll
        // (verified from the default-config node as well).
        boolean deletedWhileArchived = fixture.inTransaction(tx -> fixture.store().deleteTopic(tx, audit));
        assertThat(deletedWhileArchived).isFalse();
        try (var tx = reader.begin()) {
            assertThat(reader.purgeAll(tx, audit, 100)).isEqualTo(1);
            assertThat(reader.deleteTopic(tx, audit)).isTrue();
            tx.commit();
        }
        assertThat(fixture.view(auditOk)).isEmpty();
    }

    @Test
    void does_not_drop_partition_holding_forever_rows_when_evacuation_is_disabled(PostgresDatabase database) throws Exception {
        PostgresHistory history = PostgresHistory.partitioned()
            .withPartitionDuration(Duration.ofHours(1))
            .withPartitionsAhead(2)
            .withEvacuateToArchive(false);
        TaskSchema.migrate(database.dataSource(), TaskSchema.DEFAULT_SCHEMA, history);
        PostgresStoreFixture fixture = new PostgresStoreFixture(database, database.dataSource(), TaskSchema.DEFAULT_SCHEMA, history);
        fixture.store().prepare();

        int topic = fixture.topic("keep");
        int node = fixture.node("node-a");
        // No finite retention set -> all outcomes are Retention.forever()
        long kept = fixture.push(topic, "forever-row");
        fixture.complete(topic, node, fixture.claim(topic, node).getFirst(), StoreFixture.succeeded());

        Instant futureNow = fixture.store().clock().instant().plus(Duration.ofHours(5));
        fixture.store().maintainHistory(futureNow, Duration.ofSeconds(30), () -> true);

        assertThat(fixture.view(kept)).as("partition with forever row must not be dropped when evacuation is off").isPresent();
    }

    @Test
    void store_provider_parses_partitioned_history_options(PostgresDatabase database) throws SQLException {
        PostgresTaskStore store = (PostgresTaskStore) new PostgresStoreProvider().create(database.dataSource(), Map.of(
            "schema", "part_tasks",
            "schema-mode", SchemaMode.MIGRATE.label(),
            "history", "partitioned",
            "partition-duration", "PT2H",
            "partitions-ahead", "3",
            "evacuate-to-archive", "true",
            "archive-topics", "audit, billing"
        ));
        store.prepare();

        assertThat(store.history().isPartitioned()).isTrue();
        assertThat(store.history().partitionDuration()).isEqualTo(Duration.ofHours(2));
        assertThat(store.history().partitionsAhead()).isEqualTo(3);
        assertThat(store.history().evacuateToArchive()).isTrue();
        assertThat(store.history().archiveTopics()).containsExactlyInAnyOrder("audit", "billing");
        assertThat(database.rows("SELECT relkind::text FROM pg_class WHERE oid = 'part_tasks.task'::regclass"))
            .extracting(row -> row.getFirst())
            .containsExactly("p");
    }
}
