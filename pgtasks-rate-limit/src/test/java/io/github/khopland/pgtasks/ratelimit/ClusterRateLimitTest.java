package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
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
        SlidingCounter.Admission all = counter.admit(1_000, 1_000, 6, 100);
        assertThat(all.reserved()).isEqualTo(6);

        // No decay inside a saturated window: the next slot comes when the previous window starts to age.
        SlidingCounter.Admission held = counter.admit(1_100, 1_000, 6, 100);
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
        SlidingCounter.Admission early = counter.admit(999, 1_000, 100, 100);
        assertThat(early.reserved()).isEqualTo(100);
        // Another node moves the window on and claims 40 in the new one.
        SlidingCounter.Admission late = counter.admit(1_000, 1_000, 200, 40);
        assertThat(late.reserved()).isEqualTo(40);

        counter.settle(early, 10, 1_001);
        assertThat(counter.previous()).isEqualTo(10);
        assertThat(counter.current()).isEqualTo(40);

        // Two windows on, nothing it reserved still counts, so there is nothing to give back.
        SlidingCounter.Admission stale = counter.admit(1_500, 1_000, 200, 5);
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

        SlidingCounter.Admission one = first.update("work", (state, now) -> state.admit(now, HOUR, 3, 10));
        assertThat(one.reserved()).isEqualTo(3);
        assertThat(second.update("work", (state, now) -> state.admit(now, HOUR, 3, 10)).waits()).as("another node sees it spent").isTrue();

        first.update("work", (state, now) -> {
            state.settle(one, 1, now);
            return true;
        });
        assertThat(second.update("work", (state, now) -> state.admit(now, HOUR, 3, 10)).reserved()).isEqualTo(2);
    }

    @EveryStore
    void nodes_take_turns_on_one_counter(TaskStore store) throws Exception {
        SharedWindows first = windows(store), second = windows(store);
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int index = 0; index < 40; index++) {
                SharedWindows node = index % 2 == 0 ? first : second;
                futures.add(pool.submit(() -> node.update("work", (state, now) -> {
                    SlidingCounter.Admission admitted = state.admit(now, HOUR, 1_000_000, 5);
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
        assertThat(first.<Long>update("work", (state, now) -> state.current() + state.previous())).as("no count lost between the nodes").isEqualTo(40);
    }

    @EveryStore
    void a_counter_left_as_it_was_is_not_written(TaskStore store) {
        ExtensionContext[] kept = new ExtensionContext[1];
        TaskEngine.builder().store(store).extension(Extension.of("ClusterRateLimit", context -> kept[0] = context)).build().prepare();
        SharedWindows windows = new SharedWindows(kept[0]);
        long windowStart = windows.<Long>update("clocked", (state, now) -> {
            state.admit(now, 1_000, 5, 1);
            return state.windowStart();
        });
        assertThat(windowStart).as("on the store's clock").isCloseTo(store.clock().millis(), within(60_000L)).isEqualTo(windowStart / 1_000 * 1_000);
        Optional<ExtensionEntry> before = kept[0].transact("Reading", transaction -> kept[0].data().get(transaction, "clocked"));

        assertThat(windows.<Boolean>update("clocked", (state, now) -> state.changed())).isFalse();
        Optional<ExtensionEntry> after = kept[0].transact("Reading", transaction -> kept[0].data().get(transaction, "clocked"));
        assertThat(after.map(ExtensionEntry::version)).isEqualTo(before.map(ExtensionEntry::version));
        assertThat(SharedWindows.decode(after.orElseThrow().value()).current()).isEqualTo(1);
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
        assertThat(windows(store).<Long>update("work", (state, now) -> state.current() + state.previous()))
            .as("three claimed, the rest of each reservation handed back").isEqualTo(3);
    }

    @Test
    void a_counter_that_fails_holds_the_topic_back_instead_of_claiming_without_a_limit() throws Exception {
        CountDownLatch asked = new CountDownLatch(2);
        ClusterRateLimit.Counters failing = new ClusterRateLimit.Counters() {
            @Override
            public <R> R update(String topic, ClusterRateLimit.Update<R> action) {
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
}
