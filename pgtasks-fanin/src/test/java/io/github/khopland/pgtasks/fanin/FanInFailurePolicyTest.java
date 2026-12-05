package io.github.khopland.pgtasks.fanin;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskEngineBuilder;
import io.github.khopland.pgtasks.engine.TaskObserver;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The join failure policies on every store. Children are steered by identifier: one ending in
 * {@code :filter} is filtered, {@code :fail} fails into the dead letters (no retries), and the rest
 * succeed; children pushed suspended stay in the queue until a test cancels them.
 */
class FanInFailurePolicyTest {

    private static final TopicRef<String> PARTS = TopicRef.of("parts", String.class);
    private static final TopicRef<String> MERGE = TopicRef.of("merge", String.class);
    private static final TopicRef<String> COMPENSATE = TopicRef.of("compensate", String.class);

    /** One engine node with a FanIn of these rules, recording what reached the join and failure topics. */
    private static final class Node implements AutoCloseable {
        final TaskEngine engine;
        final List<String> merged;
        final List<String> compensated;

        Node(TaskStore store, FanIn fanIn, List<String> merged, List<String> compensated, Extension... more) {
            this.merged = merged;
            this.compensated = compensated;
            TaskEngineBuilder builder = TaskEngine.builder().store(store).extension(fanIn);
            for (Extension extension : more) {
                builder.extension(extension);
            }
            this.engine = builder
                .configure("fanin", tasks -> tasks
                    .topic(PARTS, batch -> batch.decide(task -> {
                        if (task.identifier().endsWith(":filter")) {
                            return Decision.filtered("nothing to do");
                        }
                        if (task.identifier().endsWith(":fail")) {
                            return Decision.failed("broken");
                        }
                        return Decision.success();
                    }), topic -> topic.batchSize(4).concurrency(2).retry(Retry.none()))
                    .eachTask(MERGE, task -> merged.add(task.identifier() + "=" + task.payload()))
                    .eachTask(COMPENSATE, task -> compensated.add(task.identifier() + "=" + task.payload())))
                .build()
                .start();
        }

        Node(TaskStore store, FanIn fanIn) {
            this(store, fanIn, new CopyOnWriteArrayList<>(), new CopyOnWriteArrayList<>());
        }

        List<Long> push(String barrierKey, List<String> children, boolean suspended) {
            List<Creation<String>> creations = FanIn.batch(barrierKey, children, (child, i) -> {
                Creation<String> creation = Creation.of(barrierKey + ":" + child, child);
                return suspended ? creation.asSuspended() : creation;
            });
            return engine.tasks().independently().push(PARTS, Insertion.APPEND, creations).stream()
                .map(pushed -> Objects.requireNonNull(pushed.id()))
                .toList();
        }

        OperatorView view() {
            return engine.operatorViews().stream().filter(v -> v.name().equals("fan-in")).findFirst().orElseThrow();
        }

        @Override
        public void close() {
            engine.close();
        }
    }

    /** "succeeded/unsuccessful {results} reason first=identifier" */
    private static String describe(JoinSummary summary) {
        JoinSummary.Child first = summary.firstUnsuccessful();
        return summary.succeeded() + "/" + summary.unsuccessful() + " " + summary.unsuccessfulResults() + " " + summary.reason()
            + (first == null ? "" : " first=" + first.identifier() + ":" + first.result());
    }

    private static FanIn fanIn(String rule, FailurePolicy policy) {
        return FanIn.builder()
            .join(rule, PARTS, MERGE, FanInFailurePolicyTest::describe, join -> join.failurePolicy(policy))
            .build();
    }

    private static FailurePolicy failFast() {
        return FailurePolicy.failFast(COMPENSATE, FanInFailurePolicyTest::describe);
    }

    @EveryStore
    void every_policy_joins_when_all_children_succeed_or_are_filtered(TaskStore store) {
        List<FailurePolicy> policies = List.of(FailurePolicy.waitForSuccess(), FailurePolicy.countTerminal(), failFast());
        FanIn.Builder builder = FanIn.builder();
        for (FailurePolicy policy : policies) {
            builder.join(policy.kind().label(), PARTS, MERGE, FanInFailurePolicyTest::describe, join -> join.failurePolicy(policy));
        }
        try (Node node = new Node(store, builder.build())) {
            for (FailurePolicy policy : policies) {
                String key = "all-" + policy.kind().label();
                List<Creation<String>> creations = FanIn.batch(key, List.of("a", "b", "c:filter"),
                    (child, i) -> Creation.of(key + ":" + child, child).withHeader(FanIn.RULE_HEADER, policy.kind().label()));
                node.engine.tasks().independently().push(PARTS, Insertion.APPEND, creations);
            }
            TaskTester.of(node.engine).awaitIdle();

            assertThat(node.merged).containsExactlyInAnyOrder(
                "all-wait=3/0 {} COMPLETED",
                "all-count-terminal=3/0 {} COMPLETED",
                "all-fail-fast=3/0 {} COMPLETED");
            assertThat(node.compensated).isEmpty();
        }
    }

    @EveryStore
    void count_terminal_joins_with_a_summary_once_every_child_finished(TaskStore store) {
        FanIn fanIn = fanIn("count", FailurePolicy.countTerminal());
        try (Node node = new Node(store, fanIn)) {
            TaskTester tester = TaskTester.of(node.engine);
            node.push("mix", List.of("ok", "x:filter", "y:fail"), false);
            long parked = node.push("mix-parked", List.of("p"), true).getFirst();
            // A child of "mix" by its identifier but not by the header the rule reads: it doesn't count.
            node.engine.tasks().independently().push(PARTS, "mix:extra", "extra");
            node.engine.admin().cancel("parts", List.of(parked));
            tester.awaitIdle();
            assertThat(node.merged).containsExactly("mix-parked=0/1 {CANCELLED=1} COMPLETED first=mix-parked:p:CANCELLED");
            node.merged.clear();

            // Not yet: 2 succeeded, the third waits in the dead letters.
            assertThat(fanIn.barriers()).singleElement().satisfies(status -> {
                assertThat(status.barrierKey()).isEqualTo("mix");
                assertThat(status.succeeded()).isEqualTo(2);
                assertThat(status.unsuccessful()).isZero();
                assertThat(status.finished()).isEqualTo(2);
                assertThat(status.expected()).isEqualTo(3);
            });

            // Discarding the dead letter finishes it, unsuccessfully: the barrier joins with the summary.
            assertThat(node.engine.admin().discard("parts", TaskQuery.ALL)).isEqualTo(1);
            tester.awaitIdle();
            assertThat(node.merged).containsExactly("mix=2/1 {DISCARDED=1} COMPLETED first=mix:y:fail:DISCARDED");
            assertThat(fanIn.barriers()).isEmpty();
            assertThat(node.compensated).isEmpty();

        }
    }

    @EveryStore
    void wait_records_unsuccessful_children_but_holds_the_barrier_until_triggered(TaskStore store) {
        FanIn fanIn = fanIn("wait", FailurePolicy.waitForSuccess());
        try (Node node = new Node(store, fanIn)) {
            TaskTester tester = TaskTester.of(node.engine);
            List<Long> ids = node.push("w", List.of("a", "b", "c"), true);
            node.engine.admin().cancel("parts", List.of(ids.get(0)));
            node.engine.admin().cancel("parts", List.of(ids.get(1)));
            tester.awaitIdle();

            assertThat(node.merged).isEmpty();
            assertThat(fanIn.barriers()).singleElement().satisfies(status -> {
                assertThat(status.policy()).isEqualTo(FailurePolicy.Kind.WAIT);
                assertThat(status.succeeded()).isZero();
                assertThat(status.unsuccessful()).isEqualTo(2);
                assertThat(status.unsuccessfulResults()).isEqualTo(Map.of(TaskObserver.Result.CANCELLED, 2));
            });
            assertThat(node.view().rows()).singleElement().satisfies(row -> assertThat(row.values())
                .containsEntry("policy", "wait")
                .containsEntry("finished", "2 / 3")
                .containsEntry("succeeded", "0")
                .containsEntry("failed", "2 (cancelled 2)"));

            assertThat(fanIn.triggerNow("wait", "w")).isTrue();
            tester.awaitIdle();
            assertThat(node.merged).containsExactly("w=0/2 {CANCELLED=2} TRIGGERED first=w:a:CANCELLED");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void fail_fast_pushes_the_failure_task_once_and_ignores_later_children(TaskStore store) {
        FanIn fanIn = fanIn("ff", failFast());
        try (Node node = new Node(store, fanIn)) {
            TaskTester tester = TaskTester.of(node.engine);
            List<Long> held = node.push("f", List.of("a", "b", "c", "d"), true);
            node.engine.admin().release("parts", List.of(held.get(0)));
            tester.awaitIdle();
            assertThat(node.view().rows()).singleElement().satisfies(row -> assertThat(row.values())
                .containsEntry("policy", "fail-fast -> compensate")
                .containsEntry("finished", "1 / 4"));

            node.engine.admin().cancel("parts", List.of(held.get(1)));
            tester.awaitIdle();
            assertThat(node.compensated).containsExactly("f=1/1 {CANCELLED=1} FAILED_FAST first=f:b:CANCELLED");
            assertThat(fanIn.barriers()).isEmpty();

            // Later children, however they end, change nothing.
            node.engine.admin().cancel("parts", List.of(held.get(2)));
            node.engine.admin().release("parts", List.of(held.get(3)));
            tester.awaitIdle();
            assertThat(node.compensated).hasSize(1);
            assertThat(node.merged).isEmpty();
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void expired_children_finish_unsuccessfully(TaskStore store) throws InterruptedException {
        FanIn fanIn = fanIn("exp", FailurePolicy.countTerminal());
        try (Node node = new Node(store, fanIn)) {
            TaskTester tester = TaskTester.of(node.engine);
            Instant deadline = store.clock().instant().plusMillis(500);
            node.engine.tasks().independently().push(PARTS, Insertion.APPEND,
                FanIn.batch("e", List.of("a", "b"), (child, i) -> i == 0
                    ? Creation.of("e:" + child, child)
                    : Creation.of("e:" + child, child).asSuspended().withExpiresAt(deadline)));
            tester.awaitIdle();
            assertThat(node.merged).isEmpty();

            if (store.clock() instanceof ManualClock) {
                tester.advance(Duration.ofSeconds(1));
            } else {
                while (!store.clock().instant().isAfter(deadline.plusMillis(100))) {
                    Thread.sleep(50);
                }
            }
            tester.awaitIdle();
            assertThat(node.merged).containsExactly("e=1/1 {EXPIRED=1} COMPLETED first=e:b:EXPIRED");
        }
    }

    @EveryStore
    void fail_fast_is_exactly_once_when_children_fail_concurrently_on_two_nodes(TaskStore store) throws Exception {
        assertConcurrentCancellations(store, failFast(), (merged, compensated) -> {
            assertThat(merged).isEmpty();
            assertThat(compensated).singleElement().satisfies(line -> assertThat(line).startsWith("c=6/1 {CANCELLED=1} FAILED_FAST first=c:"));
        });
    }

    @EveryStore
    void count_terminal_joins_once_when_children_finish_concurrently_on_two_nodes(TaskStore store) throws Exception {
        assertConcurrentCancellations(store, FailurePolicy.countTerminal(), (merged, compensated) -> {
            assertThat(compensated).isEmpty();
            assertThat(merged).singleElement().satisfies(line -> assertThat(line).startsWith("c=6/18 {CANCELLED=18} COMPLETED first=c:"));
        });
    }

    private void assertConcurrentCancellations(TaskStore store, FailurePolicy policy,
                                               java.util.function.BiConsumer<List<String>, List<String>> check) throws Exception {
        List<String> merged = new CopyOnWriteArrayList<>();
        List<String> compensated = new CopyOnWriteArrayList<>();
        FanIn first = fanIn("c", policy);
        FanIn second = fanIn("c", policy);
        try (Node one = new Node(store, first, merged, compensated);
             Node two = new Node(store, second, merged, compensated)) {
            TaskTester tester = TaskTester.of(one.engine, two.engine);
            List<String> children = new ArrayList<>();
            for (int i = 0; i < 24; i++) {
                children.add("k" + i);
            }
            List<Long> ids = one.push("c", children, true);
            // Six succeed first, so the summary has both kinds.
            one.engine.admin().release("parts", ids.subList(0, 6));
            tester.awaitIdle();

            List<Long> rest = ids.subList(6, ids.size());
            ExecutorService pool = Executors.newFixedThreadPool(8);
            try {
                List<Future<?>> futures = new ArrayList<>();
                for (int i = 0; i < rest.size(); i++) {
                    TaskEngine engine = (i % 2 == 0 ? one : two).engine;
                    long id = rest.get(i);
                    futures.add(pool.submit(() -> engine.admin().cancel("parts", List.of(id))));
                }
                for (Future<?> future : futures) {
                    future.get();
                }
            } finally {
                pool.shutdownNow();
            }
            tester.awaitIdle();

            check.accept(merged, compensated);
            assertThat(first.barriers()).isEmpty();
        }
    }

    @EveryStore
    void a_rolled_back_completion_leaves_the_barrier_untouched(TaskStore store) {
        AtomicBoolean veto = new AtomicBoolean(true);
        Extension vetoCancellations = Extension.of("VetoCancel", context -> context.completionHook(batch -> {
            if (batch.topic().equals(PARTS) && veto.get()
                && batch.tasks().stream().anyMatch(t -> t.result() == TaskObserver.Result.CANCELLED)) {
                throw new IllegalStateException("simulated completion rollback");
            }
        }));
        FanIn fanIn = fanIn("rb", failFast());
        List<String> compensated = new CopyOnWriteArrayList<>();
        try (Node node = new Node(store, fanIn, new CopyOnWriteArrayList<>(), compensated, vetoCancellations)) {
            TaskTester tester = TaskTester.of(node.engine);
            List<Long> held = node.push("r", List.of("a", "b"), true);

            assertThatThrownBy(() -> node.engine.admin().cancel("parts", List.of(held.get(0))))
                .hasStackTraceContaining("simulated completion rollback");
            tester.awaitIdle();
            assertThat(compensated).isEmpty();
            assertThat(fanIn.barriers()).singleElement().satisfies(status -> {
                assertThat(status.unsuccessful()).isZero();
                assertThat(status.finished()).isZero();
            });

            veto.set(false);
            node.engine.admin().cancel("parts", List.of(held.get(0)));
            tester.awaitIdle();
            assertThat(compensated).containsExactly("r=0/1 {CANCELLED=1} FAILED_FAST first=r:a:CANCELLED");
            assertThat(fanIn.barriers()).isEmpty();
        }
    }

    @EveryStore
    void reads_and_completes_barriers_stored_by_0_3_0(TaskStore store) throws SQLException {
        FanIn fanIn = FanIn.builder()
            .join("legacy", PARTS, MERGE, FanInFailurePolicyTest::describe, join -> join.barrierKeyOf(FanIn.prefixBefore(":")))
            .build();
        Instant opened = Instant.ofEpochMilli(1_764_000_000_000L);
        try (Node node = new Node(store, fanIn)) {
            TaskTester tester = TaskTester.of(node.engine);
            try (StoreTransaction tx = store.begin()) {
                // As 0.3.0 wrote them: expected,completed,createdAtMillis.
                store.putExtensionEntry(tx, "FanIn", "b/legacy/old-1", "3,2," + opened.toEpochMilli(), 0L);
                store.putExtensionEntry(tx, "FanIn", "b/legacy/old-2", "4,1," + opened.toEpochMilli(), 0L);
                tx.commit();
            }
            assertThat(fanIn.barriers()).extracting(BarrierStatus::barrierKey, BarrierStatus::succeeded, BarrierStatus::unsuccessful,
                    BarrierStatus::expected, BarrierStatus::createdAt)
                .containsExactly(
                    org.assertj.core.groups.Tuple.tuple("old-1", 2, 0, 3, opened),
                    org.assertj.core.groups.Tuple.tuple("old-2", 1, 0, 4, opened));

            node.engine.tasks().independently().push(PARTS, "old-1:last", "x");
            long held = Objects.requireNonNull(node.engine.tasks().independently()
                .push(PARTS, Insertion.APPEND, List.of(Creation.of("old-2:held", "y").asSuspended())).getFirst().id());
            node.engine.admin().cancel("parts", List.of(held));
            tester.awaitIdle();

            assertThat(node.merged).containsExactly("old-1=3/0 {} COMPLETED");
            assertThat(fanIn.barriers()).singleElement().satisfies(status -> {
                assertThat(status.barrierKey()).isEqualTo("old-2");
                assertThat(status.succeeded()).isEqualTo(1);
                assertThat(status.unsuccessful()).isEqualTo(1);
                assertThat(status.createdAt()).isEqualTo(opened);
            });
            try (StoreTransaction tx = store.begin()) {
                ExtensionEntry rewritten = store.extensionEntry(tx, "FanIn", "b/legacy/old-2").orElseThrow();
                assertThat(rewritten.value()).startsWith("2|4|1|" + opened.toEpochMilli() + "|CANCELLED=1|");
                tx.rollback();
            }
        }
    }

    @org.junit.jupiter.api.Test
    void rejects_a_null_policy_and_shows_policies_by_label() {
        assertThatThrownBy(() -> FanIn.builder().join("x", PARTS, MERGE, Function.<JoinSummary>identity().andThen(Object::toString),
            join -> join.failurePolicy(null))).isInstanceOf(NullPointerException.class);
        assertThat(FailurePolicy.countTerminal().toString()).isEqualTo("count-terminal");
        assertThat(failFast().toString()).isEqualTo("fail-fast -> compensate");
        assertThat(failFast().failureTopic()).isEqualTo(COMPENSATE);
        assertThat(FailurePolicy.waitForSuccess().failureTopic()).isNull();
    }
}
