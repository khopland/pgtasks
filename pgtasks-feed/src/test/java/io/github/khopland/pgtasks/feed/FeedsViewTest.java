package io.github.khopland.pgtasks.feed;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.feed.source.FeedSource;
import io.github.khopland.pgtasks.feed.source.LiveBridge;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** The {@code feeds} view: how far behind each partition is, whether its reads fail, and what can be done with it. */
class FeedsViewTest {

    private static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);
    private static final String P = FeedSource.SINGLE;

    private final List<String> received = new CopyOnWriteArrayList<>();
    private TaskEngine engine;

    @AfterEach
    void stop() {
        if (engine != null) {
            engine.close();
        }
    }

    @Test
    void it_shows_lag_and_failing_reads_and_offers_what_each_source_can_do() throws Exception {
        ListSource orders = new ListSource(P);
        orders.append(P, 5);
        orders.failReads(true);
        LiveBridge<String> prices = LiveBridge.builder(new LiveBridgeTest.Broadcast()).waitTime(Duration.ZERO).build();
        Feeds feeds = Feeds.of(
            Feed.builder("orders", orders).into(EVENTS, entry -> Creation.of("orders", entry)).pollInterval(Duration.ofHours(1)).build(),
            Feed.builder("prices", prices).into(EVENTS, price -> Creation.of("prices", price)).build(),
            Feed.builder("queue", new ListQueue(1, 60_000)).into(EVENTS, message -> Creation.of("queue", message)).build());
        engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.promoteEvery(Duration.ofMillis(20))))
            .configure("events", tasks -> tasks.eachTask(EVENTS, task -> received.add(task.payload())))
            .extension(feeds)
            .build()
            .start();
        OperatorView view = engine.operatorViews().stream().filter(each -> each.name().equals("feeds")).findFirst().orElseThrow();

        await("a failed read", () -> status(feeds, "orders").failures() > 0);
        PartitionStatus failing = status(feeds, "orders");
        assertThat(failing.lag()).as("nothing read yet").isEqualTo(5L);
        assertThat(failing.failingSince()).isNotNull();
        OperatorView.Row row = row(view, "orders/" + P);
        assertThat(row.values()).containsEntry("lag", 5L).containsKey("failing").containsKey("failures");
        assertThat(row.values()).as("a source that doesn't describe itself is named by its class")
            .containsEntry("source", "ListSource").containsEntry("source-type", "ListSource");
        assertThat(row.actions()).contains("pause", "pause-feed", "read-now", "seek", "beginning", "latest", "seek-time", "replay", "replay-time");

        assertThat(row(view, "prices/" + P).actions()).as("a live feed has no position to move")
            .containsExactlyInAnyOrder("pause", "pause-feed", "read-now");
        assertThat(row(view, "prices/" + P).values()).doesNotContainKey("lag")
            .as("a bridge says what it bridges").containsEntry("source", "Broadcast, live").containsEntry("source-type", "LiveBridge");
        assertThat(view.rows().stream().filter(each -> each.key().startsWith("queue/")).findFirst().orElseThrow().actions())
            .as("a queue's broker keeps its position").containsExactlyInAnyOrder("pause", "pause-feed", "read-now");

        orders.failReads(false);
        action(view, "read-now").execute("orders/" + P, Map.of());
        await("the entries and the lag to go", () -> received.size() == 5 && status(feeds, "orders").lag() == 0L);
        PartitionStatus caughtUp = status(feeds, "orders");
        assertThat(caughtUp.failures()).isZero();
        assertThat(caughtUp.failingSince()).isNull();
        assertThat(row(view, "orders/" + P).values()).containsEntry("lag", 0L).doesNotContainKeys("failing", "failures");
    }

    private static PartitionStatus status(Feeds feeds, String feed) {
        return feeds.status(feed).getFirst();
    }

    private static OperatorView.Row row(OperatorView view, String key) {
        return view.rows().stream().filter(each -> each.key().equals(key)).findFirst().orElseThrow();
    }

    private static OperatorView.Action action(OperatorView view, String name) {
        return view.actions().stream().filter(each -> each.name().equals(name)).findFirst().orElseThrow();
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
