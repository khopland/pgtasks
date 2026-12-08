package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Waiting for results over Postgres: the completion's NOTIFY wakes a waiter on another node. */
class PushAndAwaitPostgresTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);

    private EngineFixture fixture;

    @AfterEach
    void stop() {
        if (fixture != null) {
            fixture.close();
        }
    }

    @Test
    void a_waiter_on_another_node_hears_each_result_at_commit(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        fixture.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> Decision.success("receipt " + task.payload())))
            .with(TopicSettings.defaults().withBatchSize(50))));
        // A heartbeat far longer than the test: only the notifications can wake the waiter in time.
        TaskEngine waiter = fixture.start("waiter", List.of(), settings -> settings.withHeartbeat(Duration.ofHours(1), Duration.ofDays(1)));

        assertThat(waiter.tasks().pushAndAwait(WORK, "one", "1", Duration.ofSeconds(10))).isEqualTo("receipt 1");

        // Many at once, completed in batches of 50: one message names every awaited task of a batch.
        List<Long> ids = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            ids.add(waiter.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("many-" + i, Integer.toString(i)).awaited()).id());
        }
        for (int i = 0; i < ids.size(); i++) {
            TaskView done = waiter.tasks().result(ids.get(i)).get(10, TimeUnit.SECONDS);
            assertThat(done.outcome()).isEqualTo(Outcome.SUCCEEDED);
            assertThat(done.output()).isEqualTo("receipt " + i);
        }
    }
}
