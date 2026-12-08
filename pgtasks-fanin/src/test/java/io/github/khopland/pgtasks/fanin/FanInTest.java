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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FanInTest {

    private static final TopicRef<String> PARTS = TopicRef.of("parts", String.class);
    private static final TopicRef<String> MERGE = TopicRef.of("merge", String.class);

    @EveryStore
    void fires_join_atomically_once_every_child_completes(TaskStore store) {
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("invoice", PARTS, MERGE, summary -> "merge:" + summary.barrierKey(),
                join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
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
            .join("order", PARTS, MERGE, summary -> "ship:" + summary.barrierKey(),
                join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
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
                assertThat(status.succeeded()).isEqualTo(2);
                assertThat(status.unsuccessful()).isZero();
                assertThat(status.policy()).isEqualTo(FailurePolicy.Kind.COUNT_TERMINAL);
                assertThat(status.expected()).isEqualTo(3);
            });

            OperatorView view = engine.operatorViews().stream().filter(v -> v.name().equals("fan-in")).findFirst().orElseThrow();
            assertThat(view.rows()).singleElement().satisfies(row -> {
                assertThat(row.key()).isEqualTo("order/ord-7");
                assertThat(row.values()).containsEntry("finished", "2 / 3").containsEntry("succeeded", "2").containsEntry("failed", "0")
                    .containsEntry("policy", "count-terminal");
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
            .join("rollback-test", PARTS, MERGE, summary -> summary.barrierKey(),
                join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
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
            .join("ops", PARTS, MERGE, summary -> summary.barrierKey(),
                join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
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

    @EveryStore
    void high_concurrency_children_complete_barrier_cleanly(TaskStore store) {
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("parallel", PARTS, MERGE, summary -> "done:" + summary.barrierKey(),
                join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
            .barrierTtl(java.time.Duration.ofHours(1))
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("parallel", tasks -> tasks
                .eachTask(PARTS, task -> { }, topic -> topic.batchSize(1).concurrency(8))
                .eachTask(MERGE, task -> merged.add(task.identifier() + "=" + task.payload())))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            List<String> items = java.util.stream.IntStream.range(0, 24).mapToObj(i -> "item-" + i).toList();
            engine.tasks().independently().push(PARTS, Insertion.APPEND,
                FanIn.batch("batch-99", items, (item, i) -> Creation.of("batch-99:" + i, item)));

            tester.awaitIdle();
            assertThat(merged).containsExactly("batch-99=done:batch-99");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @Test
    void abandoned_barrier_expires_when_barrier_ttl_is_configured() {
        io.github.khopland.pgtasks.spi.ManualClock clock = io.github.khopland.pgtasks.spi.ManualClock.startingNow();
        io.github.khopland.pgtasks.memory.InMemoryTaskStore store = new io.github.khopland.pgtasks.memory.InMemoryTaskStore(clock);
        FanIn fanIn = FanIn.builder()
            .join("ttl-rule", PARTS, MERGE, summary -> summary.barrierKey(),
                join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
            .barrierTtl(java.time.Duration.ofMinutes(10))
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("ttl", tasks -> tasks
                .topic(PARTS, batch -> batch.decide(task -> Decision.suspended()))
                .eachTask(MERGE, task -> { }))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            fanIn.open("ttl-rule", "abandoned-1", 5);
            assertThat(fanIn.barriers()).hasSize(1);

            tester.advance(java.time.Duration.ofMinutes(11));
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void header_based_rule_needs_no_identifier_prefix_and_preserves_workflow_flow_lineage(TaskStore store) {
        TopicRef<String> START = TopicRef.of("start-workflow", String.class);
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("header-join", PARTS, MERGE, summary -> "summary:" + summary.barrierKey())
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("wf", tasks -> tasks
                .topic(START, batch -> batch.decide(task -> {
                    // Notice arbitrary child identifiers with no barrier key prefix at all!
                    List<Creation<String>> children = FanIn.batch("wf-42", List.of("alpha", "beta", "gamma"),
                        (item, i) -> Creation.of("arbitrary-" + item, item));
                    children.forEach(c -> task.push(PARTS, Insertion.APPEND, c));
                    return Decision.success();
                }))
                .eachTask(PARTS, task -> { }, topic -> topic.batchSize(1).concurrency(3))
                .eachTask(MERGE, task -> merged.add(task.identifier() + "=" + task.payload())))
            .build()
            .start()) {

            TaskTester tester = TaskTester.of(engine);
            long rootId = engine.tasks().independently().push(START, "workflow-root", "go").id();
            tester.awaitIdle();

            assertThat(merged).containsExactly("wf-42=summary:wf-42");
            assertThat(fanIn.barriers()).isEmpty();

            // admin().flow(rootId) spans the root task, all 3 children, AND the fan-in join task!
            var flow = engine.admin().flow(rootId, 100);
            assertThat(flow).hasSize(5);
            assertThat(flow).extracting(v -> v.topic() + ":" + v.identifier())
                .containsExactlyInAnyOrder(
                    "start-workflow:workflow-root",
                    "parts:arbitrary-alpha",
                    "parts:arbitrary-beta",
                    "parts:arbitrary-gamma",
                    "merge:wf-42");
        }
    }

    @EveryStore
    void children_pushed_with_the_header_names_of_0_4_0_still_join_their_barrier(TaskStore store) {
        List<String> merged = new CopyOnWriteArrayList<>();
        FanIn fanIn = FanIn.builder()
            .join("header-join", PARTS, MERGE, summary -> "summary:" + summary.barrierKey())
            .build();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(fanIn)
            .configure("upgrade", tasks -> tasks
                .eachTask(PARTS, task -> { })
                .eachTask(MERGE, task -> merged.add(task.identifier() + "=" + task.payload())))
            .build()
            .start()) {

            // As FanIn.batch in 0.4.0 marked them: dotted names only.
            List<Creation<String>> children = List.of(
                Creation.of("old-a", "a").withHeader("pgtasks.fanin.barrier", "old-42").withHeader("pgtasks.fanin.expected", "2"),
                Creation.of("old-b", "b").withHeader("pgtasks.fanin.barrier", "old-42"));
            engine.tasks().independently().push(PARTS, Insertion.APPEND, children);

            TaskTester.of(engine).awaitIdle();
            assertThat(merged).containsExactly("old-42=summary:old-42");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @Test
    void batch_marks_children_with_both_header_names_for_nodes_not_yet_upgraded() {
        List<Creation<String>> children = FanIn.batch("inv-7", List.of("a", "b"), (item, i) -> Creation.of("inv-7:" + i, item));

        assertThat(children.getFirst().headers()).containsEntry(FanIn.BARRIER_HEADER, "inv-7").containsEntry("pgtasks.fanin.barrier", "inv-7")
            .containsEntry(FanIn.EXPECTED_HEADER, "2").containsEntry("pgtasks.fanin.expected", "2");
        assertThat(children.get(1).headers()).containsEntry(FanIn.BARRIER_HEADER, "inv-7").containsEntry("pgtasks.fanin.barrier", "inv-7")
            .doesNotContainKeys(FanIn.EXPECTED_HEADER, "pgtasks.fanin.expected");
        assertThat(FanIn.BARRIER_HEADER).isEqualTo("pgtasks-fanin-barrier");
    }
}
