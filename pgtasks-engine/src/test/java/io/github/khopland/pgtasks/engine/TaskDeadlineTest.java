package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TaskDeadlineTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);

    @Test
    void work_nobody_started_by_its_deadline_never_runs_and_is_reported_as_expired() {
        ManualClock clock = ManualClock.startingNow();
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        Map<String, Instant> ran = new ConcurrentHashMap<>();
        List<BatchListener.Completed> hooked = new CopyOnWriteArrayList<>();
        List<BatchListener.Completed> listened = new CopyOnWriteArrayList<>();
        Extension spy = Extension.of("spy", context -> {
            context.completionHook(batch -> hooked.addAll(batch.tasks()));
            context.batchListener((topic, tasks) -> listened.addAll(tasks));
        });

        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(spy)
            .configure("mod", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> {
                ran.put(task.identifier(), task.findExpiresAt().orElse(Instant.EPOCH));
                return Decision.success();
            })))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            Instant pushed = clock.instant();
            List<Long> ids = engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
                Creation.of("in-time", "x").withTtl(Duration.ofHours(1)),
                Creation.of("late", "x").withDelay(Duration.ofHours(1)).withTtl(Duration.ofMinutes(10)).withReference("ref-late"),
                Creation.of("parked", "x").asSuspended().withExpiresAt(pushed.plus(Duration.ofMinutes(10))).withHeader("h", "v")))
                .stream().map(each -> each.id()).toList();
            tester.awaitIdle();

            assertThat(ran).containsOnlyKeys("in-time");
            assertThat(ran.get("in-time")).as("the handler sees the deadline").isEqualTo(pushed.plus(Duration.ofHours(1)));
            hooked.clear();
            listened.clear();

            tester.advance(Duration.ofHours(2));
            tester.awaitIdle();

            assertThat(ran).as("the delayed task's run time came after its deadline").containsOnlyKeys("in-time");
            assertThat(hooked).extracting(BatchListener.Completed::taskId).containsExactlyInAnyOrder(ids.get(1), ids.get(2));
            assertThat(hooked).allSatisfy(done -> {
                assertThat(done.result()).isEqualTo(TaskObserver.Result.EXPIRED);
                assertThat(done.attempt()).isZero();
            });
            assertThat(hooked).filteredOn(done -> done.taskId() == ids.get(1)).singleElement()
                .satisfies(done -> assertThat(done.reference()).isEqualTo("ref-late"));
            assertThat(hooked).filteredOn(done -> done.taskId() == ids.get(2)).singleElement()
                .satisfies(done -> assertThat(done.headers()).containsEntry("h", "v"));
            assertThat(listened).containsExactlyInAnyOrderElementsOf(hooked);
            assertThat(tester.task(ids.get(1)).outcome()).isEqualTo(Outcome.EXPIRED);
            assertThat(tester.task(ids.get(2)).outcome()).isEqualTo(Outcome.EXPIRED);
            assertThat(tester.counts(WORK).total()).isZero();
        }
    }
}
