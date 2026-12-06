package io.github.khopland.pgtasks.micrometer;

import java.time.Duration;
import java.time.InstantSource;
import java.util.List;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Lag;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.test.MemoryFeed;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Feed gauges: lag, the cursor's age, failing reads, and pauses, per partition. */
class FeedMetricsTest {

    private static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);

    /** Five entries, and reads that fail until told otherwise. */
    static final class Flaky implements CursorSource<String, Long>, Lag<Long> {
        private final List<String> entries = List.of("a", "b", "c", "d", "e");
        volatile boolean failing = true;

        @Override
        public CursorCodec<Long> cursors() {
            return CursorCodec.number();
        }

        @Override
        public Long beginning(String partition) {
            return 0L;
        }

        @Override
        public Page<String, Long> read(String partition, Long cursor, int max) {
            if (failing) {
                throw new IllegalStateException("can't be read");
            }
            int from = Math.toIntExact(cursor);
            int to = Math.min(entries.size(), from + max);
            return Page.of(entries.subList(from, to), (long) to, to < entries.size());
        }

        @Override
        public long behind(String partition, Long cursor) {
            return entries.size() - cursor;
        }
    }

    private TaskEngine engine;

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
    }

    @Test
    void each_partition_has_its_lag_cursor_age_failures_and_pause() throws Exception {
        Flaky orders = new Flaky();
        MemoryFeed<String> prices = MemoryFeed.partitioned("eu", "us");
        Feeds feeds = Feeds.of(
            Feed.builder("orders", orders).into(EVENTS, entry -> Creation.of("orders", entry)).pollInterval(Duration.ofHours(1)).build(),
            Feed.builder("prices", prices).into(EVENTS, price -> Creation.of("prices", price)).pollInterval(Duration.ofMillis(50)).build());
        MeterRegistry registry = new SimpleMeterRegistry();
        new FeedMetrics(feeds, Duration.ZERO, InstantSource.system()).bindTo(registry);
        assertThat(registry.find(FeedMetrics.FAILURES).gauges()).as("none until the engine runs").isEmpty();
        assertThat(registry.get(FeedMetrics.PARTITIONS).gauge().value()).isZero();

        engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.promoteEvery(Duration.ofMillis(20))))
            .configure("events", tasks -> tasks.eachTask(EVENTS, _ -> { }))
            .extension(feeds)
            .build()
            .start();
        await("a failed read", () -> value(registry, FeedMetrics.FAILURES, "orders", "0") >= 1);
        assertThat(value(registry, FeedMetrics.LAG, "orders", "0")).isEqualTo(5);
        assertThat(value(registry, FeedMetrics.FAILING, "orders", "0")).isNotNegative();
        assertThat(value(registry, FeedMetrics.CURSOR_AGE, "orders", "0")).as("it never moved").isNaN();
        assertThat(value(registry, FeedMetrics.PAUSED, "orders", "0")).isZero();
        assertThat(registry.find(FeedMetrics.FAILURES).tag("feed", "prices").gauges()).hasSize(2);
        assertThat(registry.get(FeedMetrics.PARTITIONS).gauge().value()).isEqualTo(3);

        orders.failing = false;
        feeds.pollNow("orders");
        await("the feed to catch up", () -> value(registry, FeedMetrics.LAG, "orders", "0") == 0);
        assertThat(value(registry, FeedMetrics.FAILURES, "orders", "0")).isZero();
        assertThat(value(registry, FeedMetrics.FAILING, "orders", "0")).isZero();
        assertThat(value(registry, FeedMetrics.CURSOR_AGE, "orders", "0")).isBetween(0.0, 60.0);

        feeds.pause("prices", "eu");
        assertThat(value(registry, FeedMetrics.PAUSED, "prices", "eu")).isOne();
        assertThat(value(registry, FeedMetrics.PAUSED, "prices", "us")).isZero();
        prices.appendTo("us", List.of("1", "2"));
        await("the lag of a memory feed", () -> value(registry, FeedMetrics.LAG, "prices", "us") == 0);
    }

    /** As a scrape does: every gauge read, the partitions first. */
    private static double value(MeterRegistry registry, String name, String feed, String partition) {
        registry.get(FeedMetrics.PARTITIONS).gauge().value();
        Gauge gauge = registry.find(name).tag("feed", feed).tag("partition", partition).gauge();
        return gauge == null ? Double.NaN : gauge.value();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }
}
