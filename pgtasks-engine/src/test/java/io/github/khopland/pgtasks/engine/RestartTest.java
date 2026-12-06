package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Review 2026-11-21: stop() switched the reloads off for good, so an engine started again ignored notifications. */
class RestartTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private static final TopicRef<String> OTHER = TopicRef.of("other", String.class);

    @Test
    void an_engine_started_again_after_a_stop_processes_and_hears_notifications() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        List<String> handled = new CopyOnWriteArrayList<>();
        // An hour between heartbeats: only a notification can carry the deletion below.
        TaskGlobals slowHeartbeat = globals -> globals.heartbeat(Duration.ofHours(1), Duration.ofHours(2));
        TaskEngine engine = TaskEngine.builder().store(store).globals(slowHeartbeat)
            .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> {
                handled.add(task.payload());
                return Decision.success();
            })))
            .build();
        try {
            engine.start();
            engine.stop(Duration.ofSeconds(5));
            engine.start();

            long id = engine.tasks().independently().push(WORK, "a", "after the restart").id();
            // Deleting the topic needs the task finished, not only handled: wait for its commit.
            EngineFixture.await("the task to run", Duration.ofSeconds(5), () -> handled.contains("after the restart")
                && engine.admin().find(id).map(view -> view.state().equals("succeeded")).orElse(false));

            try (TaskEngine other = TaskEngine.builder().store(store).globals(slowHeartbeat)
                .configure("other", tasks -> tasks.topic(OTHER, batch -> batch.decide(task -> Decision.success())))
                .build().start()) {
                other.admin().deleteTopic("work");
                EngineFixture.await("the deletion to reach the restarted engine", Duration.ofSeconds(5),
                    () -> !engine.processing().contains("work"));
            }
        } finally {
            engine.stop(Duration.ofSeconds(5));
        }
    }

    /**
     * Review 2026-11-24: a stop interrupted while it waited for running batches kept the stopped
     * workers, so a start after it found the topics running and never launched their workers.
     */
    @Test
    void an_engine_started_again_after_an_interrupted_stop_processes_its_topics() throws Exception {
        List<String> handled = new CopyOnWriteArrayList<>();
        CountDownLatch slowStarted = new CountDownLatch(1), release = new CountDownLatch(1);
        TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore())
            .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> {
                if (task.payload().equals("slow")) {
                    slowStarted.countDown();
                    release.await(10, TimeUnit.SECONDS);
                }
                handled.add(task.payload());
                return Decision.success();
            })))
            .build();
        try {
            engine.start();
            engine.tasks().independently().push(WORK, "a", "slow");
            assertThat(slowStarted.await(5, TimeUnit.SECONDS)).isTrue();

            Thread stopping = Thread.ofPlatform().start(() -> engine.stop(Duration.ofSeconds(30)));
            EngineFixture.await("the stop to begin", Duration.ofSeconds(5), () -> !engine.running());
            Thread.sleep(200);
            stopping.interrupt();
            stopping.join(Duration.ofSeconds(10));
            assertThat(stopping.isAlive()).isFalse();
            release.countDown();

            engine.start();
            engine.tasks().independently().push(WORK, "b", "after the restart");
            EngineFixture.await("the task to run", Duration.ofSeconds(5), () -> handled.contains("after the restart"));
        } finally {
            release.countDown();
            engine.stop(Duration.ofSeconds(5));
        }
    }
}
