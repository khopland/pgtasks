package io.github.khopland.pgtasks.postgres;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Review 2026-11-21: no way to move a 1.x application's queued tasks to 2.0. */
class LegacyImportTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresStoreFixture.extension();

    /** The 1.x table as task-jdbc's changelog creates it on Postgres, unpartitioned (the importer only reads it). */
    private static void legacyTable(PostgresDatabase database) {
        database.execute("""
            CREATE TABLE task (
                topic       varchar(250) NOT NULL,
                sequence    bigserial NOT NULL,
                identifier  varchar(500) NOT NULL,
                state       numeric(1) NOT NULL DEFAULT 1 CHECK (state BETWEEN 0 AND 8),
                descent     numeric(1) NOT NULL DEFAULT 1 CHECK (descent BETWEEN 1 AND 6),
                owner       varchar(250),
                created     timestamp NOT NULL DEFAULT (CURRENT_TIMESTAMP AT TIME ZONE 'UTC'),
                completed   timestamp,
                input       text,
                output      text,
                reference   varchar(500),
                scheduled   timestamp,
                PRIMARY KEY (topic, sequence)
            )
            """);
        // ready, ready, failed, suspended, succeeded, delayed into the future, active, and another topic
        database.execute("""
            INSERT INTO task (topic, identifier, state, input, reference, scheduled, completed, output) VALUES
                ('ASSESSMENT', 'p1', 1, 'first', 'ref-1', NULL, NULL, NULL),
                ('ASSESSMENT', 'p2', 1, 'second', NULL, NULL, NULL, NULL),
                ('ASSESSMENT', 'p3', 3, 'broken', NULL, NULL, CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'boom'),
                ('ASSESSMENT', 'p4', 4, 'waiting', NULL, NULL, NULL, NULL),
                ('ASSESSMENT', 'p5', 6, 'done', NULL, NULL, CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok'),
                ('ASSESSMENT', 'p6', 1, 'later', NULL, (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') + interval '1 day', NULL, NULL),
                ('ASSESSMENT', 'p7', 0, 'was running', NULL, NULL, NULL, NULL),
                ('Notify', 'n1', 1, 'hello', NULL, NULL, NULL, NULL)
            """);
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    @Test
    void unfinished_tasks_carry_over_in_order_with_their_state(PostgresDatabase database) throws Exception {
        legacyTable(database);

        LegacyImport.Report report = LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults());

        assertThat(report.unfinished()).containsEntry("assessment", 6L).containsEntry("notify", 1L);
        assertThat(report.finished()).containsEntry("assessment", 0L);
        assertThat(database.rows("""
            SELECT q.identifier, q.state::text, q.payload, q.reference, q.run_at IS NOT NULL
            FROM pgtasks.queue q JOIN pgtasks.topic tp ON tp.id = q.topic_id
            WHERE tp.name = 'assessment' ORDER BY q.task_id
            """)).containsExactly(
            row("p1", "ready", "first", "ref-1", false),
            row("p2", "ready", "second", null, false),
            row("p3", "dead_letter", "broken", null, false),
            row("p4", "suspended", "waiting", null, false),
            row("p6", "scheduled", "later", null, true),
            row("p7", "ready", "was running", null, false));
        assertThat(database.rows("SELECT error->>'type' FROM pgtasks.queue WHERE identifier = 'p3'")).containsExactly(List.of("task1.failed"));

        // The store claims them in the 1.x order.
        PostgresTaskStore store = new PostgresTaskStore(database.dataSource(), SchemaMode.NONE);
        try (StoreTransaction transaction = store.begin()) {
            int topic = store.findTopic(transaction, "assessment").orElseThrow();
            int node = store.registerNode(transaction, "importer-test", null, null);
            List<TaskStore.ClaimedTask> claimed = store.claim(transaction, TaskStore.ClaimRequest.of(topic, node, Ordering.FIFO, 10)).tasks();
            assertThat(claimed).extracting(TaskStore.ClaimedTask::identifier).containsExactly("p1", "p2", "p7");
            transaction.rollback();
        }

        assertThat(LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults()).skipped())
            .as("a second run leaves imported topics alone").containsExactly("assessment", "notify");
    }

    @Test
    void history_comes_along_when_asked_for(PostgresDatabase database) throws Exception {
        legacyTable(database);

        LegacyImport.Report report = LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults().withHistory());

        assertThat(report.finished()).containsEntry("assessment", 1L);
        assertThat(database.rows("SELECT outcome::text, output FROM pgtasks.task WHERE identifier = 'p5'")).containsExactly(List.of("succeeded", "ok"));
    }

    @Test
    void imports_into_a_schema_named_otherwise(PostgresDatabase database) throws Exception {
        legacyTable(database);
        TaskSchema.migrate(database.dataSource(), "billing_tasks");

        LegacyImport.Report report = LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults().withHistory().withSchema("billing_tasks"));

        assertThat(report.total()).isEqualTo(8);
        assertThat(database.count("SELECT count(*) FROM billing_tasks.task")).isEqualTo(1);
        assertThat(database.count("SELECT count(*) FROM billing_tasks.queue")).isEqualTo(7);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task")).as("the default schema is left alone").isZero();
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).as("the default schema is left alone").isZero();
        assertThat(LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults().withSchema("billing_tasks")).skipped())
            .containsExactly("assessment", "notify");
    }

    @Test
    void topic_names_that_would_clash_stop_the_import_before_anything_is_copied(PostgresDatabase database) throws Exception {
        legacyTable(database);

        assertThatThrownBy(() -> LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults().withTopicNames(legacy -> "all")))
            .hasMessageContaining("would both become topic all");
        assertThat(database.count("SELECT count(*) FROM pgtasks.task")).isZero();
    }

    @Test
    void preview_reports_counts_and_skipped_topics_without_writing_anything(PostgresDatabase database) throws Exception {
        legacyTable(database);

        LegacyImport.Preview before = LegacyImport.preview(database.dataSource(), LegacyImport.Options.defaults());

        assertThat(before.skipped()).isEmpty();
        assertThat(before.topics()).containsOnlyKeys("assessment", "notify");
        assertThat(before.topics().get("assessment")).isEqualTo(new LegacyImport.TopicPreview("ASSESSMENT", "assessment", 6L, 1L));
        assertThat(before.topics().get("notify")).isEqualTo(new LegacyImport.TopicPreview("Notify", "notify", 1L, 0L));
        assertThat(before.totalUnfinished()).isEqualTo(7L);
        assertThat(before.totalFinished()).isEqualTo(1L);
        assertThat(database.count("SELECT count(*) FROM pgtasks.topic")).as("preview creates no topics").isZero();
        assertThat(database.count("SELECT count(*) FROM pgtasks.task")).as("preview inserts no tasks").isZero();

        assertThatThrownBy(() -> LegacyImport.preview(database.dataSource(), LegacyImport.Options.defaults().withTopicNames(legacy -> "all")))
            .hasMessageContaining("would both become topic all");

        // Import one topic, then preview everything: the imported one is reported as skipped.
        LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults().withTopics("ASSESSMENT"::equals));

        LegacyImport.Preview after = LegacyImport.preview(database.dataSource(), LegacyImport.Options.defaults());
        assertThat(after.skipped()).containsExactly("assessment");
        assertThat(after.topics()).containsOnlyKeys("notify");
        assertThat(after.totalUnfinished()).isEqualTo(1L);
        assertThat(after.totalFinished()).isZero();
        assertThat(database.count("SELECT count(*) FROM pgtasks.topic")).as("notify topic still not created").isEqualTo(1L);
    }

    @Test
    void topic_filter_migrates_incrementally_topic_by_topic(PostgresDatabase database) throws Exception {
        legacyTable(database);

        LegacyImport.Report first = LegacyImport.run(database.dataSource(),
            LegacyImport.Options.defaults().withTopics(Set.of("ASSESSMENT")::contains));
        assertThat(first.unfinished()).containsOnlyKeys("assessment").containsEntry("assessment", 6L);
        assertThat(first.skipped()).isEmpty();
        assertThat(database.rows("SELECT name FROM pgtasks.topic ORDER BY name")).containsExactly(row("assessment"));

        LegacyImport.Report second = LegacyImport.run(database.dataSource(),
            LegacyImport.Options.defaults().withTopics(Set.of("Notify")::contains));
        assertThat(second.unfinished()).containsOnlyKeys("notify").containsEntry("notify", 1L);
        assertThat(second.skipped()).isEmpty();
        assertThat(database.rows("SELECT name FROM pgtasks.topic ORDER BY name")).containsExactly(row("assessment"), row("notify"));

        LegacyImport.Report third = LegacyImport.run(database.dataSource(), LegacyImport.Options.defaults());
        assertThat(third.unfinished()).isEmpty();
        assertThat(third.skipped()).containsExactly("assessment", "notify");
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).isEqualTo(7L);
        assertThat(database.count("SELECT count(*) FROM pgtasks.task")).isZero();
    }

    @Test
    void legacy_zone_converts_naive_timestamps_into_timestamptz(PostgresDatabase database) throws Exception {
        database.execute("""
            CREATE TABLE task (
                topic       varchar(250) NOT NULL,
                sequence    bigserial NOT NULL,
                identifier  varchar(500) NOT NULL,
                state       numeric(1) NOT NULL DEFAULT 1 CHECK (state BETWEEN 0 AND 8),
                created     timestamp NOT NULL,
                completed   timestamp,
                input       text,
                output      text,
                reference   varchar(500),
                scheduled   timestamp,
                PRIMARY KEY (topic, sequence)
            )
            """);
        // Oslo winter is UTC+1, summer is UTC+2; scheduled far in the future in summer time
        database.execute("""
            INSERT INTO task (topic, identifier, state, created, completed, scheduled, input) VALUES
                ('OSLO', 'winter', 6, TIMESTAMP '2026-01-15 12:00:00', TIMESTAMP '2026-01-15 13:30:00', NULL, 'w'),
                ('OSLO', 'summer', 1, TIMESTAMP '2026-07-15 12:00:00', NULL, TIMESTAMP '2099-07-15 14:00:00', 's')
            """);

        LegacyImport.Report report = LegacyImport.run(database.dataSource(),
            LegacyImport.Options.defaults().withHistory().withLegacyZone(ZoneId.of("Europe/Oslo")));

        assertThat(report.total()).isEqualTo(2L);
        List<List<Object>> winter = database.rows("SELECT created_at, completed_at FROM pgtasks.task WHERE identifier = 'winter'");
        assertThat(((Timestamp) winter.getFirst().get(0)).toInstant()).isEqualTo(Instant.parse("2026-01-15T11:00:00Z"));
        assertThat(((Timestamp) winter.getFirst().get(1)).toInstant()).isEqualTo(Instant.parse("2026-01-15T12:30:00Z"));

        List<List<Object>> summer = database.rows("""
            SELECT q.created_at, q.run_at
            FROM pgtasks.queue q
            WHERE q.identifier = 'summer'
            """);
        assertThat(((Timestamp) summer.getFirst().get(0)).toInstant()).isEqualTo(Instant.parse("2026-07-15T10:00:00Z"));
        assertThat(((Timestamp) summer.getFirst().get(1)).toInstant()).isEqualTo(Instant.parse("2099-07-15T12:00:00Z"));
    }

    @Test
    void legacy_zone_handles_fixed_offset_and_existing_timestamptz_columns(PostgresDatabase database) throws Exception {
        database.execute("""
            CREATE TABLE task_offset (
                topic       varchar(250) NOT NULL,
                sequence    bigserial NOT NULL,
                identifier  varchar(500) NOT NULL,
                state       numeric(1) NOT NULL DEFAULT 1,
                created     timestamp NOT NULL,
                completed   timestamp,
                input       text,
                output      text,
                reference   varchar(500),
                scheduled   timestamp,
                PRIMARY KEY (topic, sequence)
            )
            """);
        database.execute("""
            INSERT INTO task_offset (topic, identifier, state, created, input) VALUES
                ('EAST', 'e1', 1, TIMESTAMP '2026-06-01 12:00:00', 'a'),
                ('WEST', 'w1', 1, TIMESTAMP '2026-06-01 12:00:00', 'b')
            """);

        LegacyImport.run(database.dataSource(),
            LegacyImport.Options.defaults().withTable("task_offset").withTopics("EAST"::equals).withLegacyZone(ZoneOffset.ofHours(2)));
        LegacyImport.run(database.dataSource(),
            LegacyImport.Options.defaults().withTable("task_offset").withTopics("WEST"::equals).withLegacyZone(ZoneOffset.ofHours(-5)));

        List<List<Object>> eastRow = database.rows("SELECT created_at FROM pgtasks.queue WHERE identifier = 'e1'");
        assertThat(((Timestamp) eastRow.getFirst().get(0)).toInstant()).isEqualTo(Instant.parse("2026-06-01T10:00:00Z"));
        List<List<Object>> westRow = database.rows("SELECT created_at FROM pgtasks.queue WHERE identifier = 'w1'");
        assertThat(((Timestamp) westRow.getFirst().get(0)).toInstant()).isEqualTo(Instant.parse("2026-06-01T17:00:00Z"));

        // Columns that are already timestamptz must stay at the exact same instant regardless of legacyZone.
        database.execute("""
            CREATE TABLE task_tz (
                topic       varchar(250) NOT NULL,
                sequence    bigserial NOT NULL,
                identifier  varchar(500) NOT NULL,
                state       numeric(1) NOT NULL DEFAULT 1,
                created     timestamptz NOT NULL,
                completed   timestamptz,
                input       text,
                output      text,
                reference   varchar(500),
                scheduled   timestamptz,
                PRIMARY KEY (topic, sequence)
            )
            """);
        database.execute("""
            INSERT INTO task_tz (topic, identifier, state, created, input) VALUES
                ('TZ', 'tz1', 1, TIMESTAMPTZ '2026-06-01 12:00:00+00', 'b')
            """);

        LegacyImport.run(database.dataSource(),
            LegacyImport.Options.defaults().withTable("task_tz").withLegacyZone(ZoneId.of("Europe/Oslo")));

        List<List<Object>> tzRow = database.rows("SELECT created_at FROM pgtasks.queue WHERE identifier = 'tz1'");
        assertThat(((Timestamp) tzRow.getFirst().get(0)).toInstant()).isEqualTo(Instant.parse("2026-06-01T12:00:00Z"));
    }

    @Test
    void history_copies_in_sequence_ordered_chunks_preserving_outcomes(PostgresDatabase database) throws Exception {
        legacyTable(database);
        // Add 6 more finished rows (total 7 finished for ASSESSMENT, spanning all 4 finished outcomes)
        // and 6 finished rows for Notify (exact multiple of batch size 3).
        database.execute("""
            INSERT INTO task (topic, identifier, state, input, completed, output) VALUES
                ('ASSESSMENT', 'h1', 5, 'f1', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'filtered-1'),
                ('ASSESSMENT', 'h2', 6, 's2', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'succeeded-2'),
                ('ASSESSMENT', 'h3', 7, 'r3', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'recreated-3'),
                ('ASSESSMENT', 'h4', 8, 'd4', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'redundant-4'),
                ('ASSESSMENT', 'h5', 6, 's5', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'succeeded-5'),
                ('ASSESSMENT', 'h6', 5, 'f6', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'filtered-6'),
                ('Notify', 'nh1', 6, 'n1', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok-1'),
                ('Notify', 'nh2', 6, 'n2', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok-2'),
                ('Notify', 'nh3', 6, 'n3', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok-3'),
                ('Notify', 'nh4', 6, 'n4', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok-4'),
                ('Notify', 'nh5', 6, 'n5', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok-5'),
                ('Notify', 'nh6', 6, 'n6', CURRENT_TIMESTAMP AT TIME ZONE 'UTC', 'ok-6')
            """);

        LegacyImport.Options options = LegacyImport.Options.defaults().withHistory().withHistoryBatchSize(3);
        LegacyImport.Report report = LegacyImport.run(database.dataSource(), options);

        assertThat(report.unfinished()).containsEntry("assessment", 6L).containsEntry("notify", 1L);
        assertThat(report.finished()).containsEntry("assessment", 7L).containsEntry("notify", 6L);
        assertThat(report.total()).isEqualTo(20L);

        assertThat(database.rows("""
            SELECT t.identifier, t.outcome::text, t.output
            FROM pgtasks.task t JOIN pgtasks.topic tp ON tp.id = t.topic_id
            WHERE tp.name = 'assessment' AND t.outcome IS NOT NULL
            ORDER BY t.id
            """)).containsExactly(
            row("p5", "succeeded", "ok"),
            row("h1", "filtered", "filtered-1"),
            row("h2", "succeeded", "succeeded-2"),
            row("h3", "redundant", "recreated-3"),
            row("h4", "redundant", "redundant-4"),
            row("h5", "succeeded", "succeeded-5"),
            row("h6", "filtered", "filtered-6"));

        assertThat(database.rows("""
            SELECT t.identifier
            FROM pgtasks.task t JOIN pgtasks.topic tp ON tp.id = t.topic_id
            WHERE tp.name = 'notify' AND t.outcome IS NOT NULL
            ORDER BY t.id
            """)).containsExactly(row("nh1"), row("nh2"), row("nh3"), row("nh4"), row("nh5"), row("nh6"));

        assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).as("finished rows stay out of the queue").isEqualTo(7L);

        // Re-running skips both topics without duplicating anything.
        LegacyImport.Report second = LegacyImport.run(database.dataSource(), options);
        assertThat(second.skipped()).containsExactly("assessment", "notify");
        assertThat(second.total()).isZero();
        assertThat(database.count("SELECT count(*) FROM pgtasks.task")).isEqualTo(13L);
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).isEqualTo(7L);
    }

    @Test
    void options_validate_arguments_and_provide_defaults() {
        LegacyImport.Options defaults = LegacyImport.Options.defaults();
        assertThat(defaults.table()).isEqualTo("task");
        assertThat(defaults.history()).isFalse();
        assertThat(defaults.schema()).isEqualTo(TaskSchema.DEFAULT_SCHEMA);
        assertThat(defaults.legacyZone()).isEqualTo(ZoneOffset.UTC);
        assertThat(defaults.historyBatchSize()).isEqualTo(LegacyImport.DEFAULT_HISTORY_BATCH_SIZE);
        assertThat(defaults.topics().test("ANY")).isTrue();

        assertThatThrownBy(() -> LegacyImport.Options.defaults().withHistoryBatchSize(0))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("positive");
        assertThatThrownBy(() -> LegacyImport.Options.defaults().withHistoryBatchSize(-10))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("positive");
    }
}
