package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore.NewTask;
import io.github.khopland.pgtasks.spi.TaskStore.PushRequest;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code pgtasks.push}: tasks pushed from SQL are the rows a JVM producer writes, under the same locks. */
class SqlPushTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresStoreFixture.extension();

    private final List<AutoCloseable> open = new ArrayList<>();

    @BeforeEach
    void topics(PostgresDatabase database) {
        database.execute("SELECT pgtasks.create_topic('orders'); SELECT pgtasks.create_topic('from-sql')");
    }

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable each : open.reversed()) {
            each.close();
        }
    }

    private static Long push(PostgresDatabase database, String call, Object... parameters) {
        return (Long) database.rows("SELECT pgtasks.push(" + call + ")", parameters).getFirst().getFirst();
    }

    /** The queue row's columns that a producer sets, times as offsets from created_at unless they are far off. */
    private static List<List<Object>> queued(PostgresDatabase database, String topic) {
        return database.rows("""
            SELECT q.identifier, q.state::text, q.priority, CASE WHEN q.run_at > q.created_at + interval '1000 days' THEN q.run_at::text ELSE extract(epoch FROM q.run_at - q.created_at)::text END, q.dedup_key, q.reference,
                   q.payload, q.payload_type, q.headers::text, CASE WHEN q.expires_at > q.created_at + interval '1000 days' THEN q.expires_at::text ELSE extract(epoch FROM q.expires_at - q.created_at)::text END, q.group_key,
                   q.attempt, q.claims, q.failures
            FROM pgtasks.queue q JOIN pgtasks.topic t ON t.id = q.topic_id
            WHERE t.name = ? ORDER BY q.task_id
            """, topic);
    }

    private static List<List<Object>> states(PostgresDatabase database, String topic) {
        return database.rows("SELECT identifier, payload, state FROM pgtasks.task_view WHERE topic = ? ORDER BY id", topic);
    }

    @Test
    void writes_the_rows_a_jvm_push_writes(PostgresDatabase database) throws SQLException {
        PostgresTaskStore store = new PostgresTaskStore(database.dataSource());
        Instant at = Instant.parse("2099-01-01T00:00:00Z");
        List<UnaryOperator<NewTask.Builder>> javaSide = List.of(
            task -> task,
            task -> task.payload("{\"n\":1}", "json").reference("ref").priority(7).group("tenant-a"),
            task -> task.delay(Duration.ofMinutes(5)).ttl(Duration.ofHours(1)),
            task -> task.runAt(at).expiresAt(at.plusSeconds(60)),
            task -> task.suspended(true).dedupKey("key-1"),
            task -> task.headers(Map.of("traceparent", "00-abc-def-01")));
        List<String> sqlSide = List.of(
            "",
            ", payload => '{\"n\":1}', payload_type => 'json', reference => 'ref', priority => 7, group_key => 'tenant-a'",
            ", delay => interval '5 minutes', ttl => interval '1 hour'",
            ", run_at => '2099-01-01T00:00:00Z', expires_at => '2099-01-01T00:01:00Z'",
            ", suspended => true, dedup_key => 'key-1'",
            ", headers => '{\"traceparent\": \"00-abc-def-01\"}'");
        try (StoreTransaction transaction = store.begin()) {
            int topic = store.createTopic(transaction, "from-java");
            List<NewTask> tasks = new ArrayList<>();
            for (int index = 0; index < javaSide.size(); index++) {
                tasks.add(javaSide.get(index).apply(NewTask.builder("task-" + index)).build());
            }
            store.push(transaction, PushRequest.of(topic, Insertion.APPEND, tasks));
            transaction.commit();
        }
        for (int index = 0; index < sqlSide.size(); index++) {
            push(database, "'from-sql', 'task-" + index + "'" + sqlSide.get(index));
        }

        assertThat(queued(database, "from-sql")).hasSize(6).isEqualTo(queued(database, "from-java"));
    }

    @Test
    void wakes_workers_at_commit(PostgresDatabase database) throws SQLException {
        try (Connection listener = database.connect(); Statement listen = listener.createStatement()) {
            listen.execute("LISTEN pgtasks_ready");
            long id = push(database, "'orders', 'a', 'hello'");

            assertThat(states(database, "orders")).containsExactly(List.of("a", "hello", "ready"));
            assertThat(database.count("SELECT task_id FROM pgtasks.queue")).isEqualTo(id);
            listen.execute("SELECT 1");
            var notifications = listener.unwrap(org.postgresql.PGConnection.class).getNotifications(5_000);
            assertThat(notifications).extracting(org.postgresql.PGNotification::getParameter)
                .containsExactly(String.valueOf(database.count("SELECT id FROM pgtasks.topic WHERE name = 'orders'")));
        }
    }

    @Test
    void refuses_a_topic_nobody_registered(PostgresDatabase database) {
        assertThatThrownBy(() -> push(database, "'ordrs', 'a'"))
            .hasStackTraceContaining("Unknown topic 'ordrs'. Topics are created when the engine that processes them starts, "
                + "or explicitly with pgtasks.create_topic(); a push never creates one.");
        assertThat(database.count("SELECT count(*) FROM pgtasks.topic WHERE name = 'ordrs'")).isZero();
    }

    @Test
    void a_dedup_key_of_an_unfinished_task_returns_null(PostgresDatabase database) {
        Long first = push(database, "'orders', 'a', dedup_key => 'k'");
        Long second = push(database, "'orders', 'b', dedup_key => 'k'");

        assertThat(first).isNotNull();
        assertThat(second).isNull();
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).isEqualTo(1);
    }

    @Test
    void supersede_makes_earlier_waiting_tasks_redundant_and_leaves_active_ones(PostgresDatabase database) {
        push(database, "'orders', 'a', 'first'");
        push(database, "'orders', 'a', 'second', delay => interval '1 hour'");
        push(database, "'orders', 'a', 'running'");
        database.execute("""
            WITH node AS (INSERT INTO pgtasks.node (name) VALUES ('n') RETURNING id)
            UPDATE pgtasks.queue SET state = 'active', node_id = (SELECT id FROM node), claimed_at = now() WHERE payload = 'running'
            """);
        push(database, "'orders', 'b', 'other'");

        push(database, "'orders', 'a', 'latest', insertion => 'SUPERSEDE'");

        assertThat(states(database, "orders")).containsExactlyInAnyOrder(
            List.of("a", "running", "active"),
            List.of("b", "other", "ready"),
            List.of("a", "latest", "ready"),
            List.of("a", "first", "redundant"),
            List.of("a", "second", "redundant"));
    }

    @Test
    void replace_also_covers_suspended_tasks_and_finished_history(PostgresDatabase database) {
        push(database, "'orders', 'a', 'done'");
        database.execute("""
            WITH done AS (DELETE FROM pgtasks.queue RETURNING *)
            INSERT INTO pgtasks.task (id, topic_id, identifier, payload, created_at, outcome, attempts, completed_at)
            SELECT task_id, topic_id, identifier, payload, created_at, 'succeeded', 1, now() FROM done
            """);
        push(database, "'orders', 'a', 'parked', suspended => true");

        push(database, "'orders', 'a', 'latest', insertion => 'replace'");

        assertThat(states(database, "orders")).containsExactlyInAnyOrder(
            List.of("a", "latest", "ready"),
            List.of("a", "parked", "redundant"),
            List.of("a", "done", "redundant"));
        assertThat(database.rows("SELECT previous_outcome::text FROM pgtasks.task WHERE payload = 'done'")).containsExactly(List.of("succeeded"));
    }

    @Test
    void supersede_keeps_no_history_when_the_topic_keeps_no_redundant_tasks(PostgresDatabase database) {
        push(database, "'orders', 'a', 'first'");
        database.execute("UPDATE pgtasks.topic SET retention = '{\"redundant\": \"PT0S\"}'");

        push(database, "'orders', 'a', 'latest', insertion => 'supersede'");

        assertThat(states(database, "orders")).containsExactly(List.of("a", "latest", "ready"));
    }

    @Test
    void coalesce_updates_the_latest_waiting_task_or_queues_one(PostgresDatabase database) {
        long first = push(database, "'orders', 'a', 'v1', insertion => 'coalesce'");
        database.execute("UPDATE pgtasks.queue SET failures = 2, first_failed_at = now(), state = 'retrying', run_at = now() + interval '1 hour'");

        long second = push(database, "'orders', 'a', 'v2', insertion => 'coalesce', priority => 3, headers => '{\"n\": 1}'");
        long other = push(database, "'orders', 'b', 'v1', insertion => 'coalesce'");

        assertThat(second).isEqualTo(first);
        assertThat(other).isNotEqualTo(first);
        assertThat(database.rows("SELECT identifier, payload, state::text, priority, failures, headers::text, run_at IS NULL FROM pgtasks.queue ORDER BY task_id"))
            .containsExactly(List.of("a", "v2", "ready", 3, 0, "{\"n\": \"1\"}", true), Arrays.asList("b", "v1", "ready", 0, 0, null, true));
    }

    @Test
    void refuses_what_a_creation_refuses(PostgresDatabase database) {
        assertThatThrownBy(() -> push(database, "'orders', ''")).hasStackTraceContaining("identifier must not be empty");
        assertThatThrownBy(() -> push(database, "'orders', NULL")).hasStackTraceContaining("takes a topic and an identifier");
        assertThatThrownBy(() -> push(database, "'orders', 'a', insertion => 'upsert'")).hasStackTraceContaining("not upsert");
        assertThatThrownBy(() -> push(database, "'orders', 'a', delay => interval '1 minute', suspended => true"))
            .hasStackTraceContaining("either delayed, due at a time or suspended");
        assertThatThrownBy(() -> push(database, "'orders', 'a', delay => interval '-1 minute'")).hasStackTraceContaining("delay must be");
        assertThatThrownBy(() -> push(database, "'orders', 'a', ttl => interval '1 minute', expires_at => now()"))
            .hasStackTraceContaining("either a ttl or an expires_at");
        assertThatThrownBy(() -> push(database, "'orders', 'a', ttl => interval '0'")).hasStackTraceContaining("ttl must be positive");
        assertThatThrownBy(() -> push(database, "'orders', 'a', headers => '[1]'")).hasStackTraceContaining("JSON object of strings");
        assertThatThrownBy(() -> push(database, "'orders', 'a', headers => '{\"a\": {\"b\": 1}}'")).hasStackTraceContaining("JSON object of strings");
        assertThatThrownBy(() -> push(database, "'orders', repeat('x', 2049)")).hasStackTraceContaining("at most 2048 bytes");
        assertThatThrownBy(() -> push(database, "'orders', 'a', group_key => ''")).hasStackTraceContaining("group_key must not be empty");
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue")).isZero();
    }

    @Test
    void a_superseding_sql_push_waits_for_an_uncommitted_jvm_push_of_the_identifier(PostgresDatabase database) throws Exception {
        PostgresTaskStore store = new PostgresTaskStore(database.dataSource());
        int topic;
        try (StoreTransaction transaction = store.begin()) {
            topic = store.createTopic(transaction, "orders");
            transaction.commit();
        }
        StoreTransaction java = store.begin();
        open.add(java);
        store.push(java, PushRequest.of(topic, Insertion.SUPERSEDE, List.of(NewTask.builder("a").build())));

        try (Connection connection = database.connect(); Statement statement = connection.createStatement()) {
            statement.execute("SET lock_timeout = '200ms'");
            assertThatThrownBy(() -> statement.execute("SELECT pgtasks.push('orders', 'a', insertion => 'supersede')"))
                .hasMessageContaining("lock timeout");
            statement.execute("SELECT pgtasks.push('orders', 'b', insertion => 'supersede')");
            statement.execute("SELECT pgtasks.push('orders', 'a')");
        }
    }

    @Test
    void a_role_with_only_execute_can_push(PostgresDatabase database) throws SQLException {
        // Roles belong to the cluster, which other tests' databases share.
        String pusher = "pusher_" + database.name(), stranger = "stranger_" + database.name();
        database.execute("""
            CREATE ROLE %1$s NOLOGIN;
            GRANT USAGE ON SCHEMA pgtasks TO %1$s;
            GRANT EXECUTE ON FUNCTION pgtasks.push TO %1$s;
            CREATE ROLE %2$s NOLOGIN;
            GRANT USAGE ON SCHEMA pgtasks TO %2$s;
            """.formatted(pusher, stranger));
        try (Connection connection = database.connect(); Statement statement = connection.createStatement()) {
            statement.execute("SET ROLE " + pusher);
            statement.execute("SELECT pgtasks.push('orders', 'a', insertion => 'replace')");
            assertThatThrownBy(() -> statement.execute("SELECT count(*) FROM pgtasks.queue")).hasMessageContaining("permission denied");
            statement.execute("RESET ROLE; SET ROLE " + stranger);
            assertThatThrownBy(() -> statement.execute("SELECT pgtasks.push('orders', 'b')")).hasMessageContaining("permission denied");
        }
        assertThat(states(database, "orders")).containsExactly(Arrays.asList("a", null, "ready"));
    }
}
