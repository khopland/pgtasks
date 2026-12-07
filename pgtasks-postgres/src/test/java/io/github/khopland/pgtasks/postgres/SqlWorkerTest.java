package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code pgtasks.claim}, {@code complete} and {@code fail}: workers in any language, fenced by claim numbers. */
class SqlWorkerTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresStoreFixture.extension();

    private static int register(PostgresDatabase database, String name) {
        return ((Number) database.rows("SELECT pgtasks.register_worker(?, topics => ARRAY['mail', 'other'])", name).getFirst().getFirst()).intValue();
    }

    @BeforeEach
    void topics(PostgresDatabase database) {
        database.execute("SELECT pgtasks.create_topic('mail'); SELECT pgtasks.create_topic('other')");
    }

    @Test
    void registering_a_worker_registers_its_topics(PostgresDatabase database) {
        database.rows("SELECT pgtasks.register_worker('mailer', topics => ARRAY['mail', 'reminders'])");

        assertThat(database.rows("SELECT name FROM pgtasks.topic ORDER BY name"))
            .containsExactly(List.of("mail"), List.of("other"), List.of("reminders"));
        assertThat(database.rows("SELECT name, version FROM pgtasks.node")).containsExactly(List.of("mailer", "sql"));
    }

    /** Each claimed task as task_id, claim, identifier, attempt, payload. */
    private static List<List<Object>> claim(PostgresDatabase database, int worker, String topic, int max) {
        return database.rows("SELECT task_id, claim, identifier, attempt, payload FROM pgtasks.claim(?, ?, ?)", worker, topic, max);
    }

    private static boolean call(PostgresDatabase database, String sql, Object... parameters) {
        return (Boolean) database.rows(sql, parameters).getFirst().getFirst();
    }

    private static List<List<Object>> states(PostgresDatabase database) {
        return database.rows("SELECT identifier, state, attempt FROM pgtasks.task_view ORDER BY id");
    }

    @Test
    void claims_by_priority_then_push_order_and_completes_into_history(PostgresDatabase database) {
        database.execute("""
            SELECT pgtasks.push('mail', 'a', 'first');
            SELECT pgtasks.push('mail', 'b', 'urgent', priority => 5);
            SELECT pgtasks.push('mail', 'c', 'third');
            SELECT pgtasks.push('other', 'x', 'elsewhere');
            """);
        int worker = register(database, "mailer");

        List<List<Object>> claimed = claim(database, worker, "mail", 2);

        assertThat(claimed).extracting(row -> row.get(2), row -> row.get(3), row -> row.get(4))
            .containsExactly(org.assertj.core.groups.Tuple.tuple("b", 1, "urgent"), org.assertj.core.groups.Tuple.tuple("a", 1, "first"));
        assertThat(database.rows("SELECT identifier, node_id FROM pgtasks.queue WHERE state = 'active' ORDER BY identifier"))
            .containsExactly(List.of("a", worker), List.of("b", worker));
        long id = (Long) claimed.getFirst().get(0);
        int number = (Integer) claimed.getFirst().get(1);
        assertThat(call(database, "SELECT pgtasks.complete(?, ?, ?, output => 'sent')", worker, id, number)).isTrue();
        assertThat(call(database, "SELECT pgtasks.complete(?, ?, ?)", worker, id, number)).as("only once").isFalse();
        assertThat(database.rows("SELECT outcome::text, output, attempts FROM pgtasks.task WHERE id = ?", id))
            .containsExactly(List.of("succeeded", "sent", 1));
        assertThat(claim(database, worker, "mail", 10)).extracting(row -> row.get(2)).containsExactly("c");
        assertThat(claim(database, worker, "nothing-here", 10)).isEmpty();
    }

    @Test
    void two_workers_never_claim_the_same_task(PostgresDatabase database) throws SQLException {
        database.execute("SELECT pgtasks.push('mail', 'id-' || n) FROM generate_series(1, 10) AS n");
        int one = register(database, "one"), two = register(database, "two");
        try (Connection first = database.connect(); Statement statement = first.createStatement()) {
            first.setAutoCommit(false);
            statement.execute("SELECT * FROM pgtasks.claim(" + one + ", 'mail', 6)");
            assertThat(claim(database, two, "mail", 10)).as("skips the rows the open claim holds").hasSize(4);
            first.commit();
        }
        assertThat(database.count("SELECT count(DISTINCT node_id) FROM pgtasks.queue WHERE state = 'active'")).isEqualTo(2);
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue WHERE state = 'active'")).isEqualTo(10);
    }

    @Test
    void fail_retries_after_a_delay_or_dead_letters(PostgresDatabase database) {
        database.execute("SELECT pgtasks.push('mail', 'a'); SELECT pgtasks.push('mail', 'b')");
        int worker = register(database, "mailer");
        List<List<Object>> claimed = claim(database, worker, "mail", 2);

        assertThat(call(database, "SELECT pgtasks.fail(?, ?, ?, 'SMTP down', interval '1 hour', error_type => 'smtp')",
            worker, claimed.get(0).get(0), claimed.get(0).get(1))).isTrue();
        assertThat(call(database, "SELECT pgtasks.fail(?, ?, ?, 'no such invoice')", worker, claimed.get(1).get(0), claimed.get(1).get(1))).isTrue();

        assertThat(database.rows("SELECT identifier, state::text, failures, error::text, run_at > now() + interval '59 minutes' FROM pgtasks.queue ORDER BY identifier"))
            .containsExactly(
                List.of("a", "retrying", 1, "{\"type\": \"smtp\", \"message\": \"SMTP down\"}", true),
                java.util.Arrays.asList("b", "dead_letter", 1, "{\"message\": \"no such invoice\"}", null));
        assertThat(claim(database, worker, "mail", 10)).as("not due yet").isEmpty();

        database.execute("UPDATE pgtasks.queue SET run_at = now() - interval '1 second' WHERE identifier = 'a'");
        assertThat(claim(database, worker, "mail", 10)).as("a claim promotes due retries itself")
            .extracting(row -> row.get(2), row -> row.get(3)).containsExactly(org.assertj.core.groups.Tuple.tuple("a", 2));
    }

    @Test
    void a_worker_that_lost_its_task_can_not_finish_it(PostgresDatabase database) {
        database.execute("SELECT pgtasks.push('mail', 'a')");
        int slow = register(database, "slow"), fast = register(database, "fast");
        List<Object> first = claim(database, slow, "mail", 1).getFirst();
        // The slow worker stops beating; the next claim gives its task to another.
        database.execute("UPDATE pgtasks.node SET heartbeat_at = now() - interval '2 minutes' WHERE id = " + slow);
        assertThat(claim(database, fast, "mail", 1)).as("requeued with a backoff, not ready yet").isEmpty();
        assertThat(database.rows("SELECT state::text, expiries, error ->> 'type' FROM pgtasks.queue")).containsExactly(List.of("retrying", 1, "expired"));
        database.execute("UPDATE pgtasks.queue SET run_at = now()");
        List<Object> second = claim(database, fast, "mail", 1).getFirst();

        assertThat(second.get(1)).isEqualTo((Integer) first.get(1) + 1);
        assertThat(call(database, "SELECT pgtasks.complete(?, ?, ?)", slow, first.get(0), first.get(1))).isFalse();
        assertThat(call(database, "SELECT pgtasks.fail(?, ?, ?, 'late')", slow, first.get(0), first.get(1))).isFalse();
        assertThat(call(database, "SELECT pgtasks.complete(?, ?, ?)", fast, second.get(0), first.get(1))).as("an old claim number").isFalse();
        assertThat(call(database, "SELECT pgtasks.complete(?, ?, ?)", fast, second.get(0), second.get(1))).isTrue();
    }

    @Test
    void skips_paused_topics_and_expired_tasks(PostgresDatabase database) {
        database.execute("""
            SELECT pgtasks.push('mail', 'gone', ttl => interval '1 second');
            UPDATE pgtasks.queue SET expires_at = now() - interval '1 second';
            SELECT pgtasks.push('mail', 'live');
            UPDATE pgtasks.topic SET paused_at = now();
            """);
        int worker = register(database, "mailer");

        assertThat(claim(database, worker, "mail", 10)).isEmpty();
        database.execute("UPDATE pgtasks.topic SET paused_at = NULL");
        assertThat(claim(database, worker, "mail", 10)).extracting(row -> row.get(2)).containsExactly("live");
    }

    @Test
    void unregistering_gives_running_tasks_back_without_counting_them(PostgresDatabase database) {
        database.execute("SELECT pgtasks.push('mail', 'a'); SELECT pgtasks.push('mail', 'b')");
        int worker = register(database, "mailer");
        claim(database, worker, "mail", 2);

        assertThat(database.rows("SELECT pgtasks.unregister_worker(?)", worker)).containsExactly(List.of(2));

        assertThat(states(database)).containsExactly(List.of("a", "ready", 0), List.of("b", "ready", 0));
        assertThat(database.count("SELECT count(*) FROM pgtasks.node")).isZero();
        assertThat(call(database, "SELECT pgtasks.heartbeat(?)", worker)).isFalse();
        assertThatThrownBy(() -> claim(database, worker, "mail", 1)).hasStackTraceContaining("register again");
    }

    @Test
    void complete_keeps_no_history_for_an_outcome_the_topic_keeps_none_of(PostgresDatabase database) {
        database.execute("SELECT pgtasks.push('mail', 'a'); UPDATE pgtasks.topic SET retention = '{\"filtered\": \"PT0S\"}'");
        int worker = register(database, "mailer");
        List<Object> task = claim(database, worker, "mail", 1).getFirst();

        assertThat(call(database, "SELECT pgtasks.complete(?, ?, ?, outcome => 'filtered')", worker, task.get(0), task.get(1))).isTrue();
        assertThat(database.count("SELECT count(*) FROM pgtasks.task_view")).isZero();
        assertThatThrownBy(() -> database.rows("SELECT pgtasks.complete(1, 1, 1, outcome => 'failed')")).hasStackTraceContaining("succeeded or filtered");
    }

    @Test
    void a_role_with_execute_can_run_a_worker(PostgresDatabase database) throws SQLException {
        String role = "worker_" + database.name();
        database.execute("""
            CREATE ROLE %1$s NOLOGIN;
            GRANT USAGE ON SCHEMA pgtasks TO %1$s;
            GRANT EXECUTE ON FUNCTION pgtasks.push, pgtasks.register_worker, pgtasks.claim, pgtasks.complete TO %1$s;
            """.formatted(role));
        try (Connection connection = database.connect(); Statement statement = connection.createStatement()) {
            statement.execute("SET ROLE " + role);
            statement.execute("""
                DO $$
                DECLARE
                    w integer := pgtasks.register_worker('limited');
                    t record;
                BEGIN
                    PERFORM pgtasks.push('mail', 'a');
                    FOR t IN SELECT * FROM pgtasks.claim(w, 'mail', 5) LOOP
                        PERFORM pgtasks.complete(w, t.task_id, t.claim);
                    END LOOP;
                END
                $$
                """);
            assertThatThrownBy(() -> statement.execute("SELECT pgtasks.fail(1, 1, 1, 'x')")).hasMessageContaining("permission denied");
        }
        assertThat(states(database)).containsExactly(List.of("a", "succeeded", 1));
    }
}
