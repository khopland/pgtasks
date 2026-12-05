package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end engine behavior for ephemeral topics, {@code ephemeral + keepLastOutput},
 * sub-day {@link Retention}, and downstream {@link Insertion#COALESCE} via {@code task.coalesce(...)}.
 */
class EphemeralAndCoalesceEngineTest {

    private static final TopicRef<String> SOURCE = TopicRef.of("source", String.class);
    private static final TopicRef<String> TARGET = TopicRef.of("target", String.class);

    private final List<TaskEngine> engines = new ArrayList<>();

    @AfterEach
    void close() {
        for (TaskEngine engine : engines) {
            engine.stop(Duration.ofSeconds(5));
        }
    }

    private TaskEngine start(TaskEngine engine) {
        engines.add(engine);
        return engine.start();
    }

    @Test
    void ephemeral_topic_writes_no_history_for_succeeded_filtered_or_superseded_but_keeps_cancelled_and_failed() {
        InMemoryTaskStore store = new InMemoryTaskStore(ManualClock.startingNow());
        TaskEngine engine = start(TaskEngine.builder()
            .store(store)
            .configure("mod", tasks -> tasks.topic(SOURCE, batch -> batch.decide(task -> switch (task.payload()) {
                case "ok" -> Decision.success("done");
                case "skip" -> Decision.filtered("not needed");
                default -> Decision.failed("boom");
            }), options -> options.ephemeral().retry(Retry.none())))
            .build());
        TaskTester tester = TaskTester.of(engine);

        long okId = engine.tasks().independently().push(SOURCE, "id-ok", "ok").id();
        long skipId = engine.tasks().independently().push(SOURCE, "id-skip", "skip").id();
        long failId = engine.tasks().independently().push(SOURCE, "id-fail", "fail").id();
        tester.awaitIdle();

        // Superseded task on an ephemeral topic also leaves no redundant history.
        long delayed = engine.tasks().independently()
            .push(SOURCE, Insertion.APPEND, List.of(Creation.of("id-sup", "ok").withDelay(Duration.ofHours(1)))).getFirst().id();
        long superseding = engine.tasks().independently()
            .push(SOURCE, Insertion.SUPERSEDE, List.of(Creation.of("id-sup", "ok"))).getFirst().id();
        tester.awaitIdle();

        // Cancelled and discarded (failed) tasks still keep history.
        long toCancel = engine.tasks().independently()
            .push(SOURCE, Insertion.APPEND, List.of(Creation.of("id-cancel", "ok").asSuspended())).getFirst().id();
        assertThat(engine.admin().cancel(SOURCE.name(), TaskQuery.ids(List.of(toCancel)))).isOne();
        assertThat(engine.admin().discard(SOURCE.name(), List.of(failId))).isOne();

        assertThat(tester.find(okId)).as("ephemeral succeeded skips history").isEmpty();
        assertThat(tester.find(skipId)).as("ephemeral filtered skips history").isEmpty();
        assertThat(tester.find(delayed)).as("ephemeral superseded skips history").isEmpty();
        assertThat(tester.find(superseding)).as("ephemeral superseding succeeded skips history").isEmpty();
        assertThat(tester.find(toCancel)).as("cancelled still records history").isPresent();
        assertThat(tester.find(toCancel).orElseThrow().state()).isEqualTo("cancelled");
        assertThat(tester.find(failId)).as("discarded dead-letter (failed) still records history").isPresent();
        assertThat(tester.find(failId).orElseThrow().state()).isEqualTo("failed");
    }

    @Test
    void ephemeral_topic_with_keep_last_output_carries_previous_output_without_history() {
        InMemoryTaskStore store = new InMemoryTaskStore(ManualClock.startingNow());
        List<String> seenPrevious = new CopyOnWriteArrayList<>();
        TaskEngine engine = start(TaskEngine.builder()
            .store(store)
            .configure("mod", tasks -> tasks.topic(SOURCE, batch -> batch.decide(task -> {
                seenPrevious.add(task.findPreviousOutput().orElse("<none>"));
                return Decision.success("out-" + task.payload());
            }), options -> options.ephemeral().keepLastOutput(true)))
            .build());
        TaskTester tester = TaskTester.of(engine);

        long first = engine.tasks().independently().push(SOURCE, "person-1", "v1").id();
        tester.awaitIdle();
        long second = engine.tasks().independently().push(SOURCE, "person-1", "v2").id();
        tester.awaitIdle();

        assertThat(seenPrevious).containsExactly("<none>", "out-v1");
        assertThat(tester.find(first)).isEmpty();
        assertThat(tester.find(second)).isEmpty();
    }

    @Test
    void downstream_work_coalesce_updates_waiting_target_atomically_and_reports_coalesce_insertion_to_hooks() {
        InMemoryTaskStore store = new InMemoryTaskStore(ManualClock.startingNow());
        List<Insertion> hookInsertions = new CopyOnWriteArrayList<>();
        List<String> receivedPayloads = new CopyOnWriteArrayList<>();

        Extension recorder = new Extension() {
            @Override
            public String name() {
                return "recorder";
            }

            @Override
            public void install(ExtensionContext context) {
                context.pushHook(push -> hookInsertions.add(push.insertion()));
            }
        };

        TaskEngine engine = start(TaskEngine.builder()
            .store(store)
            .extension(recorder)
            .configure("mod", tasks -> tasks
                .topic(SOURCE, batch -> batch.decide(task -> {
                    task.coalesce(TARGET, Creation.of("shared-id", task.payload()).withDelay(Duration.ofMinutes(10)));
                    return Decision.success();
                }))
                .topic(TARGET, batch -> batch.decide(task -> {
                    receivedPayloads.add(task.payload());
                    return Decision.success();
                })))
            .build());
        TaskTester tester = TaskTester.of(engine);

        // Two source tasks in sequence both stage Work.coalesce(...) onto the same delayed target identifier.
        engine.tasks().independently().push(SOURCE, "s1", "first-state");
        tester.awaitIdle();
        engine.tasks().independently().push(SOURCE, "s2", "latest-state");
        tester.awaitIdle();

        // Advance time so the single coalesced target task becomes due and runs.
        tester.advance(Duration.ofMinutes(15));
        tester.awaitIdle();

        assertThat(receivedPayloads).containsExactly("latest-state");
        assertThat(hookInsertions).contains(Insertion.COALESCE);

        // Direct tasks.coalesce also reports Insertion.COALESCE to PushHook.
        hookInsertions.clear();
        Pushed p = engine.tasks().independently().coalesce(TARGET, "direct-id", "val");
        assertThat(p.status()).isEqualTo(Pushed.Status.QUEUED);
        assertThat(hookInsertions).containsExactly(Insertion.COALESCE);
    }

    @Test
    void sub_day_retention_purges_expired_history_via_maintain_history() {
        ManualClock clock = ManualClock.startingNow();
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        TaskEngine engine = start(TaskEngine.builder()
            .store(store)
            .configure("mod", tasks -> tasks.topic(SOURCE, batch -> batch.decide(task -> Decision.success()),
                options -> options.retain(Outcome.SUCCEEDED, Retention.of(Duration.ofHours(2)))))
            .build());
        TaskTester tester = TaskTester.of(engine);

        long id = engine.tasks().independently().push(SOURCE, "k1", "ok").id();
        tester.awaitIdle();
        assertThat(tester.find(id)).isPresent();

        tester.advance(Duration.ofHours(1));
        assertThat(tester.find(id)).as("still within 2h retention").isPresent();

        tester.advance(Duration.ofHours(2));
        assertThat(tester.find(id)).as("past 2h retention").isEmpty();
    }

    @Test
    void retention_none_is_honored_for_discard_cancel_and_producer_only_supersede() {
        InMemoryTaskStore store = new InMemoryTaskStore(ManualClock.startingNow());
        TaskEngine worker = start(TaskEngine.builder()
            .store(store)
            .node("worker")
            .configure("mod", tasks -> tasks.topic(SOURCE, batch -> batch.decide(task -> Decision.failed("boom")),
                options -> options.ephemeral()
                    .retain(Outcome.FAILED, Retention.none())
                    .retain(Outcome.CANCELLED, Retention.none())
                    .retry(Retry.none())))
            .build());
        // Producer-only node: registers no handlers for SOURCE, yet supersedes on it.
        TaskEngine producer = start(TaskEngine.builder().store(store).node("producer").build());
        TaskTester tester = TaskTester.of(worker);

        long delayed = producer.tasks().independently()
            .push(SOURCE, Insertion.APPEND, List.of(Creation.of("sup", "1").withDelay(Duration.ofHours(1)))).getFirst().id();
        long superseding = producer.tasks().independently()
            .push(SOURCE, Insertion.SUPERSEDE, List.of(Creation.of("sup", "2").asSuspended())).getFirst().id();
        assertThat(tester.find(delayed)).as("producer-only supersede respects topic's Retention.none() for REDUNDANT").isEmpty();

        assertThat(producer.admin().cancel(SOURCE.name(), List.of(superseding))).isOne();
        assertThat(tester.find(superseding)).as("cancel respects Retention.none() for CANCELLED").isEmpty();

        long failId = producer.tasks().independently().push(SOURCE, "dl", "fail").id();
        tester.awaitIdle();
        assertThat(producer.admin().discard(SOURCE.name(), List.of(failId))).isOne();
        assertThat(tester.find(failId)).as("discard respects Retention.none() for FAILED").isEmpty();
    }
}
