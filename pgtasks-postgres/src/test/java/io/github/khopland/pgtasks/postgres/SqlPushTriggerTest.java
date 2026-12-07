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
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code pgtasks.create_trigger}: writes to a table become tasks in the same commit. Runs on the default schema and on one named otherwise. */
@ParameterizedClass(name = "schema {0}")
@ValueSource(strings = {TaskSchema.DEFAULT_SCHEMA, PostgresStoreFixture.CUSTOM_SCHEMA})
class SqlPushTriggerTest {

    @RegisterExtension
    static PostgresExtension postgres = PostgresExtension.empty();

    @Parameter
    String schema;

    @BeforeEach
    void migrate(PostgresDatabase database) throws SQLException {
        TaskSchema.migrate(database.dataSource(), schema);
        database.execute("CREATE TABLE public.orders (id bigint PRIMARY KEY, status text NOT NULL, customer text)");
    }

    /** SQL written for the default schema, on this test's schema. */
    private String sql(String text) {
        return TaskSchema.qualify(text, schema);
    }

    private List<List<Object>> tasks(PostgresDatabase database) {
        return database.rows(sql("""
            SELECT v.topic, v.identifier, v.payload::jsonb ->> 'status', q.payload_type, q.headers ->> 'pgtasks-operation', q.headers ->> 'pgtasks-table'
            FROM pgtasks.task_view v JOIN pgtasks.queue q ON q.task_id = v.id ORDER BY v.id
            """));
    }

    @Test
    void an_insert_becomes_a_task_with_the_row_as_its_payload(PostgresDatabase database) {
        assertThat(database.rows(sql("SELECT pgtasks.create_trigger('orders', 'order.created')")))
            .containsExactly(List.of(schema + "_order.created"));
        assertThat(database.rows(sql("SELECT name FROM pgtasks.topic"))).as("registered").containsExactly(List.of("order.created"));

        database.execute("INSERT INTO orders (id, status, customer) VALUES (1, 'new', 'ada'), (2, 'new', 'bob')");

        assertThat(tasks(database)).containsExactly(
            List.of("order.created", "1", "new", "json", "INSERT", "public.orders"),
            List.of("order.created", "2", "new", "json", "INSERT", "public.orders"));
        assertThat(database.rows(sql("SELECT payload FROM pgtasks.queue ORDER BY task_id LIMIT 1")))
            .containsExactly(List.of("{\"id\": 1, \"status\": \"new\", \"customer\": \"ada\"}"));
    }

    @Test
    void a_rolled_back_insert_pushes_nothing(PostgresDatabase database) throws SQLException {
        database.execute(sql("SELECT pgtasks.create_trigger('orders', 'order.created')"));
        try (Connection connection = database.connect(); Statement statement = connection.createStatement()) {
            connection.setAutoCommit(false);
            statement.execute("INSERT INTO orders (id, status) VALUES (1, 'new')");
            connection.rollback();
        }
        assertThat(database.count(sql("SELECT count(*) FROM pgtasks.queue"))).isZero();
    }

    @Test
    void events_condition_and_insertion_choose_which_writes_push_and_how(PostgresDatabase database) {
        database.execute(sql("""
            SELECT pgtasks.create_trigger('public.orders', 'order.paid', events => ARRAY['update', 'delete'],
                                          insertion => 'supersede', condition => 'OLD.status <> ''paid''')
            """));
        database.execute("INSERT INTO orders (id, status) VALUES (1, 'new'), (2, 'new'), (3, 'new')");
        database.execute("UPDATE orders SET status = 'paid' WHERE id = 1");
        database.execute("UPDATE orders SET status = 'paid' WHERE id = 1");
        database.execute("UPDATE orders SET status = 'shipped' WHERE id = 2");
        database.execute("UPDATE orders SET status = 'paid' WHERE id = 2");
        database.execute("DELETE FROM orders WHERE id IN (1, 3)");

        assertThat(tasks(database)).as("no task for the inserts, the update of a paid row or the delete of one").containsExactly(
            List.of("order.paid", "1", "paid", "json", "UPDATE", "public.orders"),
            List.of("order.paid", "2", "paid", "json", "UPDATE", "public.orders"),
            List.of("order.paid", "3", "new", "json", "DELETE", "public.orders"));
        assertThat(database.rows(sql("SELECT identifier, payload::jsonb ->> 'status', state FROM pgtasks.task_view WHERE state = 'redundant'")))
            .as("the second push for row 2 superseded the first")
            .containsExactly(List.of("2", "shipped", "redundant"));
    }

    @Test
    void the_condition_is_read_with_the_callers_search_path(PostgresDatabase database) {
        database.execute("CREATE FUNCTION public.is_vip(customer text) RETURNS boolean LANGUAGE sql AS $$ SELECT customer = 'ada' $$");
        database.execute(sql("SELECT pgtasks.create_trigger('orders', 'vip.order', condition => 'is_vip(NEW.customer)')"));

        database.execute("INSERT INTO orders (id, status, customer) VALUES (1, 'new', 'ada'), (2, 'new', 'bob')");

        assertThat(tasks(database)).containsExactly(List.of("vip.order", "1", "new", "json", "INSERT", "public.orders"));
    }

    @Test
    void creating_it_again_replaces_it_and_drop_removes_it(PostgresDatabase database) {
        database.execute(sql("SELECT pgtasks.create_trigger('orders', 'order.changed')"));
        database.execute(sql("SELECT pgtasks.create_trigger('orders', 'order.changed', identifier => 'customer', events => ARRAY['UPDATE'])"));
        database.execute("INSERT INTO orders (id, status, customer) VALUES (1, 'new', 'ada')");
        database.execute("UPDATE orders SET status = 'paid'");

        assertThat(tasks(database)).containsExactly(List.of("order.changed", "ada", "paid", "json", "UPDATE", "public.orders"));
        assertThat(database.count("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'orders'::regclass")).isEqualTo(1);

        database.execute(sql("SELECT pgtasks.drop_trigger('orders', 'order.changed')"));
        database.execute(sql("SELECT pgtasks.drop_trigger('orders', 'order.changed')"));
        assertThat(database.count("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'orders'::regclass")).isZero();
    }

    @Test
    void a_long_topic_gets_a_name_within_the_limit_that_drop_finds(PostgresDatabase database) {
        String topic = "a.very.long.topic.name.that.goes.on.and.on.past.the.sixty.three.bytes.of.a.name";
        String name = (String) database.rows(sql("SELECT pgtasks.create_trigger('orders', ?)"), topic).getFirst().getFirst();

        assertThat(name).startsWith(schema + "_a.very").hasSizeLessThanOrEqualTo(63);
        assertThat(database.rows("SELECT tgname FROM pg_trigger WHERE tgrelid = 'orders'::regclass")).containsExactly(List.of(name));
        database.execute("INSERT INTO orders (id, status) VALUES (1, 'new')");
        assertThat(database.rows(sql("SELECT topic FROM pgtasks.task_view"))).containsExactly(List.of(topic));
        database.rows(sql("SELECT pgtasks.drop_trigger('orders', ?)"), topic);
        assertThat(database.count("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'orders'::regclass")).isZero();
    }

    @Test
    void a_null_identifier_fails_the_write(PostgresDatabase database) {
        database.execute(sql("SELECT pgtasks.create_trigger('orders', 'order.created', identifier => 'customer')"));

        assertThatThrownBy(() -> database.execute("INSERT INTO orders (id, status) VALUES (1, 'new')"))
            .hasStackTraceContaining("column customer is null");
        assertThat(database.count("SELECT count(*) FROM orders")).isZero();
    }

    @Test
    void refuses_what_it_can_not_make(PostgresDatabase database) {
        database.execute("CREATE TABLE public.lines (order_id bigint, line integer, PRIMARY KEY (order_id, line))");

        assertThatThrownBy(() -> database.execute(sql("SELECT pgtasks.create_trigger('lines', 'line.added')")))
            .hasStackTraceContaining("lines has no single-column primary key");
        assertThatThrownBy(() -> database.execute(sql("SELECT pgtasks.create_trigger('orders', 'x', identifier => 'nope')")))
            .hasStackTraceContaining("orders has no column nope");
        assertThatThrownBy(() -> database.execute(sql("SELECT pgtasks.create_trigger('orders', 'x', events => ARRAY['TRUNCATE'])")))
            .hasStackTraceContaining("events are one or more of INSERT, UPDATE and DELETE");
        assertThatThrownBy(() -> database.execute(sql("SELECT pgtasks.create_trigger('orders', 'x', events => ARRAY[]::text[])")))
            .hasStackTraceContaining("events are one or more of INSERT, UPDATE and DELETE");
        assertThatThrownBy(() -> database.execute(sql("SELECT pgtasks.create_trigger('orders', 'x', insertion => 'upsert')")))
            .hasStackTraceContaining("not upsert");
        assertThatThrownBy(() -> database.execute(sql("SELECT pgtasks.create_trigger('orders', '')")))
            .hasStackTraceContaining("topic of 1 to 200 characters");
        assertThat(database.count("SELECT count(*) FROM pg_trigger WHERE tgrelid IN ('orders'::regclass, 'lines'::regclass)")).isZero();
    }
}
