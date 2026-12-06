package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

final class ClusterRateLimitTest {

    @Test
    void an_idle_topic_spends_its_window_at_once_then_a_busy_one_gets_one_claim_at_a_time() {
        SlidingCounter counter = new SlidingCounter();
        WindowCounter.Admission all = counter.admit(1_000, 1_000, 6, 100);
        assertThat(all.reserved()).isEqualTo(6);

        // No decay inside a saturated window: the next slot comes when the previous window starts to age.
        WindowCounter.Admission held = counter.admit(1_100, 1_000, 6, 100);
        assertThat(held.waits()).isTrue();
        assertThat(held.delay()).isEqualTo(Duration.ofMillis(900));

        assertThat(counter.admit(2_000, 1_000, 6, 100).delay()).isEqualTo(Duration.ofMillis(167));
        assertThat(counter.admit(2_167, 1_000, 6, 100).reserved()).isEqualTo(1);
        assertThat(counter.admit(2_334, 1_000, 6, 100).reserved()).isEqualTo(1);

        // Once the busy windows are behind it, a whole window's allowance is available again.
        assertThat(counter.admit(4_000, 1_000, 6, 100).reserved()).isEqualTo(6);
    }

    @Test
    void a_reservation_takes_no_more_than_the_claim_wants() {
        SlidingCounter counter = new SlidingCounter();
        assertThat(counter.admit(0, 60_000, 1_000, 10).reserved()).isEqualTo(10);
        assertThat(counter.admit(0, 60_000, 1_000, 10).reserved()).isEqualTo(10);
        assertThat(counter.current()).isEqualTo(20);
    }

    @Test
    void what_goes_unused_after_the_window_moves_on_comes_off_the_window_it_was_counted_in() {
        SlidingCounter counter = new SlidingCounter();
        WindowCounter.Admission early = counter.admit(999, 1_000, 100, 100);
        assertThat(early.reserved()).isEqualTo(100);
        // Another node moves the window on and claims 40 in the new one.
        WindowCounter.Admission late = counter.admit(1_000, 1_000, 200, 40);
        assertThat(late.reserved()).isEqualTo(40);

        counter.settle(early, 10, 1_001);
        assertThat(counter.previous()).isEqualTo(10);
        assertThat(counter.current()).isEqualTo(40);

        // Two windows on, nothing it reserved still counts, so there is nothing to give back.
        WindowCounter.Admission stale = counter.admit(1_500, 1_000, 200, 5);
        counter.admit(3_000, 1_000, 200, 1);
        counter.settle(stale, 0, 3_000);
        assertThat(counter.previous()).isZero();
        assertThat(counter.current()).isEqualTo(1);
    }

    @Test
    void settings_are_typed_and_validated() {
        assertThat(ClusterRateLimit.WINDOW.parse("PT10S")).isEqualTo(Duration.ofSeconds(10));
        assertThat(ClusterRateLimit.WINDOW.parse("1m")).as("as the engine's own durations").isEqualTo(Duration.ofMinutes(1));
        assertThat(ClusterRateLimit.PER_WINDOW.parse(" 35 ")).isEqualTo(35L);
        assertThat(ClusterRateLimit.MODE.defaultValue()).isEqualTo(ClusterRateLimit.Mode.SLIDING);
        assertThat(ClusterRateLimit.MODE.parse("sliding")).isEqualTo(ClusterRateLimit.Mode.SLIDING);
        assertThat(ClusterRateLimit.MODE.parse(" STRICT ")).isEqualTo(ClusterRateLimit.Mode.STRICT);
        assertThatThrownBy(() -> ClusterRateLimit.MODE.parse("exact"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sliding or strict");
        assertThatThrownBy(() -> ClusterRateLimit.PER_WINDOW.parse("0.5")).isInstanceOf(NumberFormatException.class);
        assertThatThrownBy(() -> ClusterRateLimit.PER_WINDOW.parse("-1"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must not be negative");
        assertThatThrownBy(() -> ClusterRateLimit.WINDOW.checked(Duration.ofNanos(10)))
            .as("a window set in code gets the parser's check too").hasMessageContaining("cluster.window: a rate limit window must be at least a millisecond");
        assertThatThrownBy(() -> ClusterRateLimit.WINDOW.parse("PT0.0005S"))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least a millisecond");
    }

    /** The counters of an engine on the store, read and written as the extension does, under its name. */
    private static SharedWindows windows(TaskStore store) {
        ExtensionContext[] kept = new ExtensionContext[1];
        TaskEngine.builder().store(store).extension(Extension.of("ClusterRateLimit", context -> kept[0] = context)).build().prepare();
        return new SharedWindows(kept[0]);
    }

    /** An hour-long window, so a test only crosses a boundary if it runs exactly on the hour. */
    private static final long HOUR = 3_600_000;

    @EveryStore
    void an_unclaimed_reservation_is_returned_to_every_node(TaskStore store) {
        SharedWindows first = windows(store), second = windows(store);

        WindowCounter.Admission one = first.update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> state.admit(now, HOUR, 3, 10));
        assertThat(one.reserved()).isEqualTo(3);
        assertThat(second.update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> state.admit(now, HOUR, 3, 10)).waits())
            .as("another node sees it spent").isTrue();

        first.update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> {
            state.settle(one, 1, now);
            return true;
        });
        assertThat(second.update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> state.admit(now, HOUR, 3, 10)).reserved()).isEqualTo(2);
    }

    @EveryStore
    void nodes_take_turns_on_one_counter(TaskStore store) throws Exception {
        SharedWindows first = windows(store), second = windows(store);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int index = 0; index < 40; index++) {
                SharedWindows node = index % 2 == 0 ? first : second;
                futures.add(pool.submit(() -> node.update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> {
                    WindowCounter.Admission admitted = state.admit(now, HOUR, 1_000_000, 5);
                    state.settle(admitted, 1, now);
                    return true;
                })));
            }
            for (Future<?> future : futures) {
                future.get();
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(first.<Long>update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> state.used(now, HOUR)))
            .as("no count lost between the nodes").isEqualTo(40);
    }

    @EveryStore
    void a_counter_left_as_it_was_is_not_written(TaskStore store) {
        ExtensionContext[] kept = new ExtensionContext[1];
        TaskEngine.builder().store(store).extension(Extension.of("ClusterRateLimit", context -> kept[0] = context)).build().prepare();
        SharedWindows windows = new SharedWindows(kept[0]);
        long windowStart = windows.<Long>update("clocked", ClusterRateLimit.Mode.SLIDING, (state, now) -> {
            state.admit(now, 1_000, 5, 1);
            return ((SlidingCounter) state).windowStart();
        });
        assertThat(windowStart).as("on the store's clock").isCloseTo(store.clock().millis(), within(60_000L)).isEqualTo(windowStart / 1_000 * 1_000);
        Optional<ExtensionEntry> before = kept[0].transact("Reading", transaction -> kept[0].data().get(transaction, "clocked"));

        assertThat(windows.<Boolean>update("clocked", ClusterRateLimit.Mode.SLIDING, (state, now) -> state.changed())).isFalse();
        Optional<ExtensionEntry> after = kept[0].transact("Reading", transaction -> kept[0].data().get(transaction, "clocked"));
        assertThat(after.map(ExtensionEntry::version)).isEqualTo(before.map(ExtensionEntry::version));
        assertThat(((SlidingCounter) SharedWindows.decode(after.orElseThrow().value(), ClusterRateLimit.Mode.SLIDING)).current()).isEqualTo(1);
    }

    @EveryStore
    void the_extension_spends_the_shared_counter_for_its_topic_and_hands_back_what_it_did_not_claim(TaskStore store) throws Exception {
        TopicRef<String> work = TopicRef.of("work", String.class);
        try (TaskEngine engine = TaskEngine.builder().store(store)
            .extension(new ClusterRateLimit())
            .configure("work", tasks -> tasks.eachTask(work, task -> { },
                options -> options.set(ClusterRateLimit.PER_WINDOW, 100L).set(ClusterRateLimit.WINDOW, Duration.ofHours(1)).batchSize(10)))
            .build().start()) {
            for (int index = 0; index < 3; index++) {
                engine.tasks().independently().push(work, "t" + index, "x");
            }
            TaskTester.of(engine).drain(work, Duration.ofSeconds(10));
        }
        assertThat(windows(store).<Long>update("work", ClusterRateLimit.Mode.SLIDING, (state, now) -> state.used(now, HOUR)))
            .as("three claimed, the rest of each reservation handed back").isEqualTo(3);
    }

    @Test
    void a_counter_that_fails_holds_the_topic_back_instead_of_claiming_without_a_limit() throws Exception {
        CountDownLatch asked = new CountDownLatch(2);
        ClusterRateLimit.Counters failing = new ClusterRateLimit.Counters() {
            @Override
            public <R> R update(String topic, ClusterRateLimit.Mode mode, ClusterRateLimit.Update<R> action) {
                asked.countDown();
                throw new IllegalStateException("The database is gone");
            }
        };
        TopicRef<String> work = TopicRef.of("work", String.class);
        AtomicInteger handled = new AtomicInteger();
        try (TaskEngine engine = TaskEngine.builder().store(new InMemoryTaskStore(ManualClock.startingNow()))
            .extension(new ClusterRateLimit(context -> failing))
            .configure("work", tasks -> tasks.eachTask(work, task -> handled.incrementAndGet(),
                options -> options.set(ClusterRateLimit.PER_WINDOW, 100L)))
            .build().start()) {
            engine.tasks().independently().push(work, "a", "x");
            // Each claim asks the counter first, so a second question means the first claim was held back.
            assertThat(asked.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(handled).hasValue(0);
        }
    }

    @EveryStore
    void strict_mode_never_exceeds_limit_in_any_rolling_window_across_three_nodes(TaskStore store) throws Exception {
        TopicRef<String> work = TopicRef.of("work", String.class);
        long limit = 4L;
        Duration window = Duration.ofMillis(350);
        int totalTasks = 12;
        AtomicInteger handled = new AtomicInteger();
        List<Long> admittedTimestamps = Collections.synchronizedList(new ArrayList<>());
        List<TaskEngine> engines = new ArrayList<>();
        try {
            for (int node = 0; node < 3; node++) {
                WindowCounter.Admission[] lastAdmitted = new WindowCounter.Admission[1];
                ClusterRateLimit rateLimit = new ClusterRateLimit(context -> {
                    SharedWindows real = new SharedWindows(context);
                    return new ClusterRateLimit.Counters() {
                        @Override
                        public <R> R update(String topic, ClusterRateLimit.Mode mode, ClusterRateLimit.Update<R> action) {
                            long[] settled = new long[1];
                            R committed = real.update(topic, mode, (counter, now) -> {
                                WindowCounter.Admission prev = lastAdmitted[0];
                                long beforeAtAnchor = prev == null ? 0 : countAt(counter.encode(), prev.anchor());
                                R result = action.apply(counter, now);
                                if (!(result instanceof WindowCounter.Admission) && prev != null) {
                                    long afterAtAnchor = countAt(counter.encode(), prev.anchor());
                                    settled[0] = Math.max(0, beforeAtAnchor - afterAtAnchor);
                                }
                                return result;
                            });
                            if (committed instanceof WindowCounter.Admission admitted) {
                                if (!admitted.waits()) {
                                    lastAdmitted[0] = admitted;
                                    synchronized (admittedTimestamps) {
                                        for (long i = 0; i < admitted.reserved(); i++) {
                                            admittedTimestamps.add(admitted.anchor());
                                        }
                                    }
                                }
                            } else if (lastAdmitted[0] != null) {
                                long anchor = lastAdmitted[0].anchor();
                                synchronized (admittedTimestamps) {
                                    for (long i = 0; i < settled[0]; i++) {
                                        admittedTimestamps.remove(Long.valueOf(anchor));
                                    }
                                }
                                lastAdmitted[0] = null;
                            }
                            return committed;
                        }
                    };
                });
                TaskEngine engine = TaskEngine.builder()
                    .store(store)
                    .node("node-" + node)
                    .extension(rateLimit)
                    .configure("work", tasks -> tasks.eachTask(work, task -> handled.incrementAndGet(),
                        options -> options
                            .set(ClusterRateLimit.PER_WINDOW, limit)
                            .set(ClusterRateLimit.WINDOW, window)
                            .set(ClusterRateLimit.MODE, ClusterRateLimit.Mode.STRICT)
                            .batchSize(2)
                            .concurrency(2)
                            .pollInterval(Duration.ofMillis(20))))
                    .build().start();
                engines.add(engine);
            }

            for (int i = 0; i < totalTasks; i++) {
                engines.getFirst().tasks().independently().push(work, "t" + i, "payload");
            }
            TaskTester.of(engines).drain(work, Duration.ofSeconds(30));

            assertThat(handled).hasValue(totalTasks);
            List<Long> sorted = new ArrayList<>(admittedTimestamps);
            sorted.sort(Comparator.naturalOrder());
            assertThat(sorted).hasSize(totalTasks);

            long windowMillis = window.toMillis();
            for (int i = 0; i < sorted.size(); i++) {
                long start = sorted.get(i);
                int inWindow = 0;
                for (int j = i; j < sorted.size() && sorted.get(j) - start < windowMillis; j++) {
                    inWindow++;
                }
                assertThat(inWindow)
                    .as("admitted claims in rolling window [%d, %d) across all 3 nodes", start, start + windowMillis)
                    .isLessThanOrEqualTo((int) limit);
            }
        } finally {
            engines.forEach(TaskEngine::close);
        }
    }

    @EveryStore
    void live_overrides_propagate_immediately_across_nodes_and_enforce_optimistic_concurrency(TaskStore store) throws Exception {
        TopicRef<String> work = TopicRef.of("work", String.class);
        TopicRef<String> control = TopicRef.of("control", String.class);
        AtomicInteger handled = new AtomicInteger();
        ClusterRateLimit adminLimit = new ClusterRateLimit();
        ClusterRateLimit workerLimit = new ClusterRateLimit();

        try (TaskEngine adminNode = TaskEngine.builder()
                 .store(store)
                 .node("admin-node")
                 .extension(adminLimit)
                 .configure("control", tasks -> tasks.eachTask(control, task -> { }))
                 .build().start();
             TaskEngine workerNode = TaskEngine.builder()
                 .store(store)
                 .node("worker-node")
                 .extension(workerLimit)
                 .configure("work", tasks -> tasks.eachTask(work, task -> handled.incrementAndGet(),
                     options -> options
                         .set(ClusterRateLimit.PER_WINDOW, 1L)
                         .set(ClusterRateLimit.WINDOW, Duration.ofHours(1))
                         .set(ClusterRateLimit.MODE, ClusterRateLimit.Mode.STRICT)
                         .batchSize(1)
                         .pollInterval(Duration.ofMinutes(5))))
                 .build().start()) {

            // Optimistic concurrency checks before any override exists.
            assertThat(adminLimit.override("work")).isEmpty();
            assertThat(workerLimit.override("work")).isEmpty();
            assertThatThrownBy(() -> adminLimit.setOverride("work", 5L, null, null, 1L))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not at version 1");
            assertThat(adminLimit.clearOverride("work")).isFalse();
            assertThat(adminLimit.clearOverride("work", 1L)).isFalse();

            // Push 3 tasks: static limit 1/1h lets only 1 run and holds the other 2 for an hour.
            for (int i = 0; i < 3; i++) {
                adminNode.tasks().independently().push(work, "t" + i, "x");
            }
            await("the first task to be handled", Duration.ofSeconds(10), () -> handled.get() == 1);
            TaskTester.of(workerNode).awaitIdle();
            assertThat(handled).hasValue(1);
            assertThat(TaskTester.of(workerNode).counts(work).total()).isEqualTo(2);

            // Raise the limit via override on adminNode (v0 -> v1): workerNode wakes immediately and claims a 2nd task.
            ClusterRateLimit.LimitOverride v1 = adminLimit.setOverride("work", 2L, Duration.ofHours(1), null, 0L);
            assertThat(v1.version()).isPositive();
            assertThat(v1.perWindow()).isEqualTo(2L);
            assertThat(v1.window()).isEqualTo(Duration.ofHours(1));
            assertThat(v1.mode()).isNull();
            assertThat(workerLimit.override("work")).contains(v1);

            await("workerNode to wake and claim the 2nd task under override v1", Duration.ofSeconds(10), () -> handled.get() == 2);
            TaskTester.of(workerNode).awaitIdle();
            assertThat(handled).hasValue(2);
            assertThat(TaskTester.of(workerNode).counts(work).total()).isEqualTo(1);

            // Stale expectedVersion is rejected on both setOverride and clearOverride.
            assertThatThrownBy(() -> workerLimit.setOverride("work", 10L, null, null, 0L))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("not at version 0");
            assertThatThrownBy(() -> workerLimit.clearOverride("work", 99L))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("at version " + v1.version() + ", not 99");

            // Setting perWindow = 0 disables the rate limit immediately across both nodes.
            ClusterRateLimit.LimitOverride v2 = adminLimit.setOverride("work", 0L, null, null, v1.version());
            assertThat(v2.version()).isGreaterThan(v1.version());
            await("workerNode to wake and claim the 3rd task once override disables limit", Duration.ofSeconds(10), () -> handled.get() == 3);
            TaskTester.of(workerNode).awaitIdle();
            assertThat(TaskTester.of(workerNode).counts(work).total()).isZero();

            // Lowering the limit again via override takes effect immediately.
            ClusterRateLimit.LimitOverride v3 = adminLimit.setOverride("work", 1L, Duration.ofHours(1), ClusterRateLimit.Mode.STRICT, v2.version());
            assertThat(v3.version()).isGreaterThan(v2.version());
            // Clearing with stale version fails; clearing with current version succeeds.
            assertThatThrownBy(() -> adminLimit.clearOverride("work", v2.version()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("at version " + v3.version() + ", not " + v2.version());
            assertThat(adminLimit.clearOverride("work", v3.version())).isTrue();
            assertThat(adminLimit.override("work")).isEmpty();
            assertThat(workerLimit.override("work")).isEmpty();

            // An override set again never gets back a version the cleared one had.
            ClusterRateLimit.LimitOverride again = adminLimit.setOverride("work", 3L, null, null, 0L);
            assertThat(again.version()).isGreaterThan(v3.version());
            assertThatThrownBy(() -> workerLimit.setOverride("work", 10L, null, null, v1.version()))
                .as("an operator's edit of the cleared override").isInstanceOf(IllegalStateException.class);
        }
    }

    @EveryStore
    void operator_view_exposes_limits_usage_overrides_and_clear_override_action(TaskStore store) throws Exception {
        TopicRef<String> sliding = TopicRef.of("sliding", String.class);
        TopicRef<String> strict = TopicRef.of("strict", String.class);
        TopicRef<String> unlimited = TopicRef.of("unlimited", String.class);
        ClusterRateLimit rateLimit = new ClusterRateLimit();

        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(rateLimit)
            .configure("work", tasks -> {
                tasks.eachTask(sliding, task -> { },
                    options -> options.set(ClusterRateLimit.PER_WINDOW, 50L).set(ClusterRateLimit.WINDOW, Duration.ofMinutes(1)));
                tasks.eachTask(strict, task -> { },
                    options -> options.set(ClusterRateLimit.PER_WINDOW, 20L)
                        .set(ClusterRateLimit.WINDOW, Duration.ofSeconds(10))
                        .set(ClusterRateLimit.MODE, ClusterRateLimit.Mode.STRICT));
                tasks.eachTask(unlimited, task -> { });
            })
            .build().start()) {

            OperatorView view = engine.operatorViews().stream()
                .filter(v -> v.name().equals("rate-limit"))
                .findFirst()
                .orElseThrow();

            assertThat(view.title()).isEqualTo("Cluster rate limits");
            assertThat(view.columns()).extracting(OperatorView.Column::key)
                .containsExactly("topic", "mode", "limit", "used", "override", "version");

            // Push and drain 3 tasks on strict so usage is visible.
            for (int i = 0; i < 3; i++) {
                engine.tasks().independently().push(strict, "s" + i, "x");
            }
            TaskTester.of(engine).drain(strict, Duration.ofSeconds(10));

            // Initial state: sliding & strict listed, unlimited omitted; no overrides active.
            assertThat(view.rows()).extracting(OperatorView.Row::key).containsExactly("sliding", "strict");
            OperatorView.Row strictRow = view.rows().get(1);
            assertThat(strictRow.values())
                .containsEntry("topic", "strict")
                .containsEntry("mode", "strict")
                .containsEntry("limit", "20 / 10s")
                .containsEntry("used", "3 / 20")
                .containsEntry("override", false)
                .doesNotContainKey("version");
            assertThat(strictRow.actions()).containsExactly("set-override");

            Map<String, OperatorView.TopicState> states = view.topics(Set.of("sliding", "strict", "unlimited"));
            assertThat(states).containsOnlyKeys("sliding", "strict");
            assertThat(states.get("sliding")).isEqualTo(OperatorView.TopicState.of("50 / 1m", "set-override"));
            assertThat(states.get("strict")).isEqualTo(OperatorView.TopicState.of("20 / 10s (strict)", "set-override"));
            assertThat(view.topic("unlimited")).isNull();

            // Operator executes parameterized "set-override" action on sliding, then programmatic overrides on strict/unlimited.
            OperatorView.Action setAction = view.actions().stream()
                .filter(action -> action.name().equals("set-override"))
                .findFirst()
                .orElseThrow();
            assertThat(setAction.parameters()).extracting(OperatorView.Parameter::name)
                .containsExactly("perWindow", "window", "mode");
            setAction.execute("sliding", Map.of("perWindow", "10"));
            rateLimit.setOverride("unlimited", 5L, Duration.ofSeconds(30), ClusterRateLimit.Mode.STRICT);
            rateLimit.setOverride("strict", 0L);

            assertThat(view.rows()).extracting(OperatorView.Row::key).containsExactly("sliding", "strict", "unlimited");
            assertThat(view.rows().get(0).values())
                .containsEntry("limit", "10 / 1m")
                .containsEntry("override", true)
                .hasEntrySatisfying("version", version -> assertThat((Long) version).isPositive());
            assertThat(view.rows().get(0).actions()).containsExactlyInAnyOrder("set-override", "clear-override");

            assertThat(view.rows().get(1).values())
                .containsEntry("limit", "unlimited")
                .containsEntry("override", true)
                .hasEntrySatisfying("version", version -> assertThat((Long) version).isPositive());

            assertThat(view.rows().get(2).values())
                .containsEntry("mode", "strict")
                .containsEntry("limit", "5 / 30s")
                .containsEntry("override", true)
                .hasEntrySatisfying("version", version -> assertThat((Long) version).isPositive());

            assertThat(view.topic("sliding")).isEqualTo(OperatorView.TopicState.of("10 / 1m (override)", "set-override", "clear-override"));
            assertThat(view.topic("strict")).isEqualTo(OperatorView.TopicState.of("unlimited (override)", "set-override", "clear-override"));
            assertThat(view.topic("unlimited")).isEqualTo(OperatorView.TopicState.of("5 / 30s (strict, override)", "set-override", "clear-override"));

            // Operator executes "clear-override" action on sliding and unlimited.
            OperatorView.Action clearAction = view.actions().stream()
                .filter(action -> action.name().equals("clear-override"))
                .findFirst()
                .orElseThrow();
            clearAction.perform().perform("sliding");
            clearAction.perform().perform("unlimited");

            assertThat(rateLimit.override("sliding")).isEmpty();
            assertThat(rateLimit.override("unlimited")).isEmpty();
            assertThat(view.topic("sliding")).isEqualTo(OperatorView.TopicState.of("50 / 1m", "set-override"));
            assertThat(view.topic("unlimited")).isNull();
            assertThat(view.rows()).extracting(OperatorView.Row::key).containsExactly("sliding", "strict");

            // Clearing a topic without an active override throws.
            assertThatThrownBy(() -> clearAction.perform().perform("sliding"))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("No active rate limit override");
        }
    }

    @EveryStore
    void switching_between_sliding_and_strict_modes_at_runtime_works_cleanly(TaskStore store) throws Exception {
        TopicRef<String> work = TopicRef.of("work", String.class);
        AtomicInteger handled = new AtomicInteger();
        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .extension(new ClusterRateLimit())
            .overrides(Map.of("topics.work.cluster.mode", "sliding"))
            .configure("work", tasks -> tasks.eachTask(work, task -> handled.incrementAndGet(),
                options -> options.set(ClusterRateLimit.PER_WINDOW, 10L).set(ClusterRateLimit.WINDOW, Duration.ofHours(1)).batchSize(1)))
            .build().start()) {

            ClusterRateLimit rateLimit = engine.extension(ClusterRateLimit.class).orElseThrow();
            assertThat(engine.effectiveSettings()).singleElement()
                .satisfies(settings -> assertThat(settings.get("cluster.mode").value()).isEqualTo("SLIDING"));

            // Claim in SLIDING mode (writes 3-number sliding format).
            engine.tasks().independently().push(work, "s1", "x");
            TaskTester.of(engine).drain(work, Duration.ofSeconds(10));
            assertThat(handled).hasValue(1);

            // Switch to STRICT mode via live override and claim (cleanly replaces format with "strict ...").
            rateLimit.setOverride("work", 10L, Duration.ofHours(1), ClusterRateLimit.Mode.STRICT);
            assertThat(rateLimit.overrides()).singleElement().satisfies(o -> {
                assertThat(o.topic()).isEqualTo("work");
                assertThat(o.mode()).isEqualTo(ClusterRateLimit.Mode.STRICT);
            });
            engine.tasks().independently().push(work, "st1", "x");
            TaskTester.of(engine).drain(work, Duration.ofSeconds(10));
            assertThat(handled).hasValue(2);

            // Clear override (reverts to SLIDING mode) and claim again cleanly.
            assertThat(rateLimit.clearOverride("work")).isTrue();
            engine.tasks().independently().push(work, "s2", "x");
            TaskTester.of(engine).drain(work, Duration.ofSeconds(10));
            assertThat(handled).hasValue(3);
        }
    }

    @Test
    void override_api_validates_arguments_and_requires_a_running_engine() {
        ClusterRateLimit unattached = new ClusterRateLimit();
        assertThatThrownBy(() -> unattached.override("work"))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't installed in a running engine");
        assertThatThrownBy(() -> unattached.setOverride("work", 10L))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't installed in a running engine");
        assertThatThrownBy(() -> unattached.clearOverride("work"))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't installed in a running engine");

        assertThatThrownBy(() -> unattached.setOverride(" ", 10L))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must not be blank");
        assertThatThrownBy(() -> unattached.setOverride("work", -1L))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must not be negative");
        assertThatThrownBy(() -> unattached.setOverride("work", 10L, Duration.ZERO, null))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least a millisecond");
        assertThatThrownBy(() -> unattached.setOverride("work", 10L, null, null, -1L))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("0 or more");
        assertThatThrownBy(() -> unattached.clearOverride("work", 0L))
            .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least 1");
    }

    private static long countAt(String encoded, long timestamp) {
        if (!encoded.startsWith("strict ")) {
            return 0;
        }
        String prefix = timestamp + ":";
        for (String part : encoded.substring("strict ".length()).split(",", -1)) {
            if (part.startsWith(prefix)) {
                return Long.parseLong(part.substring(prefix.length()));
            }
        }
        return 0;
    }

    private static void await(String what, Duration timeout, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }
}
