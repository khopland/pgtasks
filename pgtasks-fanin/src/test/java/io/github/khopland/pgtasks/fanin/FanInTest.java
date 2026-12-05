package io.github.khopland.pgtasks.fanin;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.TaskStore;

import static org.assertj.core.api.Assertions.assertThat;

class FanInTest {

    private static final TopicRef<String> PARTS = TopicRef.of("parts", String.class);
    private static final TopicRef<String> MERGE = TopicRef.of("merge", String.class);

    @EveryStore
    void fires_join_atomically_once_every_child_completes(TaskStore store) {
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("invoice", PARTS, MERGE, FanIn.prefixBefore(":"), key -> "merge:" + key)
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("billing", tasks -> tasks
                .eachTask(PARTS, task -> { }, topic -> topic.batchSize(2).concurrency(2))
                .eachTask(MERGE, task -> merged.add(task.identifier() + "=" + task.payload())))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            List<Creation<String>> children = FanIn.batch("inv-42", List.of("a", "b", "c", "d", "e"),
                (item, i) -> Creation.of("inv-42:" + i, item));
            engine.tasks().independently().push(PARTS, Insertion.APPEND, children);

            tester.awaitIdle();
            assertThat(merged).containsExactly("inv-42=merge:inv-42");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void dead_lettered_child_holds_barrier_open_until_revived_and_visible_in_operator_view(TaskStore store) {
        AtomicBoolean failThird = new AtomicBoolean(true);
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("order", PARTS, MERGE, FanIn.prefixBefore(":"), key -> "ship:" + key)
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("orders", tasks -> tasks
                .topic(PARTS, batch -> batch.decide(task -> {
                    if (task.identifier().endsWith(":2") && failThird.get()) {
                        return Decision.failed("temporary problem");
                    }
                    return Decision.success();
                }), topic -> topic.batchSize(1).retry(Retry.none()))
                .eachTask(MERGE, task -> merged.add(task.identifier())))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            engine.tasks().independently().push(PARTS, Insertion.APPEND,
                FanIn.batch("ord-7", List.of("x", "y", "z"), (item, i) -> Creation.of("ord-7:" + i, item)));

            tester.awaitIdle();
            assertThat(merged).isEmpty();
            assertThat(fanIn.barriers()).singleElement().satisfies(status -> {
                assertThat(status.rule()).isEqualTo("order");
                assertThat(status.barrierKey()).isEqualTo("ord-7");
                assertThat(status.completed()).isEqualTo(2);
                assertThat(status.expected()).isEqualTo(3);
            });

            OperatorView view = engine.operatorViews().stream().filter(v -> v.name().equals("fan-in")).findFirst().orElseThrow();
            assertThat(view.rows()).singleElement().satisfies(row -> {
                assertThat(row.key()).isEqualTo("order/ord-7");
                assertThat(row.values()).containsEntry("progress", "2 / 3");
                assertThat(row.actions()).containsExactlyInAnyOrder("trigger-now", "discard");
            });

            // Fix the issue and revive the dead-lettered child: barrier completes immediately!
            failThird.set(false);
            assertThat(engine.admin().revive("parts", io.github.khopland.pgtasks.admin.TaskQuery.ALL)).isEqualTo(1);
            tester.awaitIdle();

            assertThat(merged).containsExactly("ord-7");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void completion_rollback_rolls_back_barrier_advance_and_join_push(TaskStore store) {
        AtomicBoolean vetoOnce = new AtomicBoolean(true);
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("rollback-test", PARTS, MERGE, FanIn.prefixBefore(":"), key -> key)
            .build();
        Extension veto = new Extension() {
            @Override
            public String name() {
                return "VetoOnce";
            }

            @Override
            public void install(ExtensionContext context) {
                context.completionHook(batch -> {
                    if (batch.topic().equals(PARTS) && vetoOnce.compareAndSet(true, false)) {
                        throw new IllegalStateException("simulated completion rollback");
                    }
                });
            }
        };
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .extension(veto)
            .configure("test", tasks -> tasks
                .eachTask(PARTS, task -> { }, topic -> topic.batchSize(1).retry(Retry.exponential(java.time.Duration.ofMillis(10), java.time.Duration.ofMillis(50))))
                .eachTask(MERGE, task -> merged.add(task.identifier())))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            engine.tasks().independently().push(PARTS, Insertion.APPEND,
                FanIn.batch("b-1", List.of("only"), (item, i) -> Creation.of("b-1:" + i, item)));

            tester.drain(PARTS);
            tester.awaitIdle();
            assertThat(merged).containsExactly("b-1");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void operator_actions_can_trigger_early_or_discard_a_barrier(TaskStore store) throws Exception {
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("ops", PARTS, MERGE, FanIn.prefixBefore(":"), key -> key)
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("ops", tasks -> tasks
                .topic(PARTS, batch -> batch.decide(task -> Decision.suspended()))
                .eachTask(MERGE, task -> merged.add(task.identifier())))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            fanIn.open("ops", "early-1", 3);
            fanIn.open("ops", "drop-2", 3);

            OperatorView view = engine.operatorViews().stream().filter(v -> v.name().equals("fan-in")).findFirst().orElseThrow();
            OperatorView.Action trigger = view.actions().stream().filter(a -> a.name().equals("trigger-now")).findFirst().orElseThrow();
            OperatorView.Action discard = view.actions().stream().filter(a -> a.name().equals("discard")).findFirst().orElseThrow();

            trigger.perform().perform("ops/early-1");
            discard.perform().perform("ops/drop-2");

            tester.awaitIdle();
            assertThat(merged).containsExactly("early-1");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }
}
