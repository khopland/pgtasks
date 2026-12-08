package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Long-running tasks over Postgres: another node sees their progress, and its request to stop one reaches the worker over NOTIFY. */
class LongRunningTasksPostgresTest {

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
    void an_operator_on_another_node_sees_progress_and_stops_the_task(PostgresDatabase database) throws Exception {
        fixture = new EngineFixture(database);
        CountDownLatch started = new CountDownLatch(1);
        // A heartbeat far longer than the test: only the notification can tell the worker in time.
        fixture.start("worker", List.of(Topic.of(WORK, batch -> batch.decide(task -> {
            task.progress(0.4, "page 12/30");
            started.countDown();
            while (!task.cancelRequested()) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    // Told to stop: the loop sees it next.
                }
            }
            return Decision.success();
        })).with(TopicSettings.defaults().withBatchDeadline(Duration.ofMinutes(5)))),
            settings -> settings.withHeartbeat(Duration.ofHours(1), Duration.ofDays(1)));
        TaskEngine operator = fixture.start("operator", List.of(), settings -> settings.withHeartbeat(Duration.ofHours(1), Duration.ofDays(1)));

        long id = operator.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("long", "payload")).id();
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();

        TaskView running = await(operator, id, view -> view.progress() != null);
        TaskProgress progress = Objects.requireNonNull(running.progress());
        assertThat(progress.fraction()).isEqualTo(0.4);
        assertThat(progress.message()).isEqualTo("page 12/30");
        assertThat(running.cancelRequestedAt()).isNull();

        assertThat(operator.admin().cancelRunning("work", List.of(id))).isOne();

        TaskView done = await(operator, id, TaskView::finished);
        assertThat(done.outcome()).isEqualTo(Outcome.CANCELLED);
        assertThat(done.progress()).isNull();
    }

    private static TaskView await(TaskEngine engine, long id, Predicate<TaskView> done) throws InterruptedException {
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (true) {
            TaskView view = engine.admin().find(id).orElseThrow();
            if (done.test(view)) {
                return view;
            }
            assertThat(System.nanoTime() - until).as("task %s as expected in time: %s", id, view).isNegative();
            Thread.sleep(20);
        }
    }
}
