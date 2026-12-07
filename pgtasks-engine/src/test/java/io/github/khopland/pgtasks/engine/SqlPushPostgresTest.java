package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Tasks pushed by {@code pgtasks.push} and by a {@code pgtasks.create_trigger} trigger run on a node, woken at commit. */
class SqlPushPostgresTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> CREATED = TopicRef.of("order.created", String.class);
    private static final TopicRef<String> INVOICES = TopicRef.of("invoice.send", String.class);

    private EngineFixture fixture;

    @AfterEach
    void stop() {
        if (fixture != null) {
            fixture.close();
        }
    }

    @Test
    void a_node_runs_tasks_pushed_from_sql_and_from_a_trigger(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        List<Task<String>> ran = new CopyOnWriteArrayList<>();
        // A poll interval far longer than the test: only the wake-up at commit can start these tasks in time.
        TopicSettings slow = TopicSettings.defaults().withPollInterval(Duration.ofHours(1));
        TaskEngine engine = fixture.start("node", List.of(
            Topic.of(CREATED, batch -> batch.decide(task -> {
                ran.add(task.task());
                return Decision.success();
            })).with(slow),
            Topic.of(INVOICES, batch -> batch.decide(task -> {
                ran.add(task.task());
                return Decision.success();
            })).with(slow)));
        database.execute("CREATE TABLE public.orders (id bigint PRIMARY KEY, customer text NOT NULL)");
        database.execute("SELECT pgtasks.create_trigger('orders', 'order.created')");

        database.execute("INSERT INTO orders VALUES (42, 'ada')");
        database.execute("SELECT pgtasks.push('invoice.send', 'invoice-7', 'send it', reference => 'order-42', headers => '{\"tenant\": \"acme\"}')");

        EngineFixture.await("both tasks ran", Duration.ofSeconds(10), () -> ran.size() == 2);
        Task<String> created = ran.stream().filter(task -> task.topic().equals(CREATED)).findFirst().orElseThrow();
        Task<String> invoice = ran.stream().filter(task -> task.topic().equals(INVOICES)).findFirst().orElseThrow();
        assertThat(created.identifier()).isEqualTo("42");
        assertThat(created.payload()).isEqualTo("{\"id\": 42, \"customer\": \"ada\"}");
        assertThat(created.headers()).containsEntry("pgtasks-operation", "INSERT").containsEntry("pgtasks-table", "public.orders");
        assertThat(invoice.identifier()).isEqualTo("invoice-7");
        assertThat(invoice.payload()).isEqualTo("send it");
        assertThat(invoice.reference()).isEqualTo("order-42");
        assertThat(invoice.headers()).isEqualTo(Map.of("tenant", "acme"));
        TaskTester.of(engine).awaitIdle();
        assertThat(database.rows("SELECT topic, state FROM pgtasks.task_view ORDER BY id"))
            .containsExactly(List.of("order.created", "succeeded"), List.of("invoice.send", "succeeded"));
    }

    @Test
    void a_sql_worker_runs_what_a_jvm_producer_pushes(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        TopicRef<String> mail = TopicRef.of("mail", String.class);
        TaskEngine producer = fixture.start("producer", List.of());
        database.execute("SELECT pgtasks.register_worker('python', topics => ARRAY['mail'])");
        long id = producer.tasks().independently().push(mail, "m-1", "hello").id();

        List<List<Object>> claimed = database.rows("""
            SELECT w.id, c.task_id, c.claim, c.payload FROM pgtasks.node w, pgtasks.claim(w.id, 'mail', 10) c WHERE w.name = 'python'

            """);
        assertThat(claimed).hasSize(1);
        assertThat(claimed.getFirst().subList(1, 4)).containsExactly(id, 1, "hello");
        database.rows("SELECT pgtasks.complete(?, ?, ?, 'done')", claimed.getFirst().get(0), id, 1);

        assertThat(TaskTester.of(producer).task(id).state()).isEqualTo("succeeded");
        assertThat(producer.admin().nodes()).extracting(node -> node.name()).contains("python");
    }
}
