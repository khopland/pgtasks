package io.github.khopland.pgtasks.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Topic selection and {@link TaskTester#deliverTwice} on Postgres, with LISTEN/NOTIFY and real transactions. */
class TopicRoutingPostgresTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> FAST = TopicRef.of("fast", String.class);
    private static final TopicRef<String> HEAVY = TopicRef.of("heavy", String.class);
    private static final TopicRef<String> PAYMENTS = TopicRef.of("payments", String.class);
    private static final TopicRef<String> RECEIPTS = TopicRef.of("receipts", String.class);

    private EngineFixture fixture;

    @AfterEach
    void stop() {
        if (fixture != null) {
            fixture.close();
        }
    }

    @Test
    void each_node_processes_only_the_topics_it_selects(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        List<String> ran = new CopyOnWriteArrayList<>();
        List<Topic<?>> topics = List.of(
            Topic.of(FAST, batch -> batch.decide(task -> {
                ran.add("fast:" + task.payload());
                return Decision.success();
            })),
            Topic.of(HEAVY, batch -> batch.decide(task -> {
                ran.add("heavy:" + task.payload());
                return Decision.success();
            })));
        TaskEngine fastNode = fixture.create("worker-fast", topics, settings -> settings).withExcluded(Set.of(HEAVY.name())).start();
        fastNode.tasks().independently().push(HEAVY, "h", "queued");
        fastNode.tasks().independently().push(FAST, "f", "now");
        EngineFixture.await("the fast task ran", Duration.ofSeconds(10), () -> ran.size() == 1);
        Thread.sleep(300);
        assertThat(ran).hasSize(1).allMatch(each -> each.startsWith("fast"));
        assertThat(database.count("SELECT count(*) FROM pgtasks.queue q JOIN pgtasks.topic t ON t.id = q.topic_id WHERE t.name = 'heavy'"))
            .isEqualTo(1);

        fixture.create("worker-heavy", topics, settings -> settings).withExcluded(Set.of(FAST.name())).start();
        EngineFixture.await("the heavy task ran", Duration.ofSeconds(10), () -> ran.contains("heavy:queued"));
        assertThat(fastNode.health().stuck()).isEmpty();
    }

    /** Books each payment in a table, on the completion's connection, and records each delivery. */
    private static final class Ledger implements BatchResource<List<Task<?>>> {
        final List<String> deliveries = new CopyOnWriteArrayList<>();

        @Override
        public List<Task<?>> open(TopicRef<?> topic, List<Task<?>> tasks) {
            tasks.forEach(task -> deliveries.add(task.id() + "/" + task.idempotencyKey()));
            return tasks;
        }

        @Override
        public void beforeCommit(List<Task<?>> tasks, Decisions decisions, Connection connection) throws SQLException {
            try (PreparedStatement insert = connection.prepareStatement("INSERT INTO public.ledger (idempotency_key) VALUES (?)")) {
                for (Task<?> task : tasks) {
                    insert.setString(1, task.idempotencyKey());
                    insert.executeUpdate();
                }
            }
        }
    }

    @Test
    void a_task_delivered_twice_keeps_only_the_second_completions_writes(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        database.execute("CREATE TABLE IF NOT EXISTS public.ledger (idempotency_key text PRIMARY KEY)");
        Ledger ledger = new Ledger();
        Topic<String> payments = Topic.of(PAYMENTS, batch -> batch.decide(task -> {
            task.push(RECEIPTS, task.identifier(), "receipt");
            return Decision.success();
        })).withResources(ledger);
        TaskEngine engine = fixture.create("node", List.of(payments, Topic.of(RECEIPTS, batch -> batch.decide(task -> Decision.success()))),
            settings -> settings).start();
        TaskTester tester = TaskTester.of(engine);
        tester.deliverTwice(PAYMENTS);

        long id = engine.tasks().independently().push(PAYMENTS, "p-1", "10 EUR").id();
        tester.drain(PAYMENTS);
        tester.awaitIdle();

        assertThat(ledger.deliveries).hasSize(2).allMatch(delivery -> delivery.equals(ledger.deliveries.getFirst()));
        assertThat(ledger.deliveries.getFirst()).startsWith(id + "/");
        // The first completion's insert rolled back with it; a primary key would have failed the second otherwise.
        assertThat(database.count("SELECT count(*) FROM public.ledger")).isEqualTo(1);
        tester.assertPushed(RECEIPTS, 1);
        assertThat(tester.task(id).state()).isEqualTo("succeeded");
    }
}
