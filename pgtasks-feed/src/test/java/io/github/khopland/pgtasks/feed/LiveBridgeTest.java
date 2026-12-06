package io.github.khopland.pgtasks.feed;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.feed.source.LiveBridge;
import io.github.khopland.pgtasks.feed.source.LiveSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A live source read through the bridge: handed over at most once, and repeatable while the node listens. */
class LiveBridgeTest {

    private static final TopicRef<String> TICKS = TopicRef.of("ticks", String.class);

    /** Publish and subscribe: a message reaches the subscribers of the moment. */
    static final class Broadcast implements LiveSource<String> {

        final Map<String, List<Consumer<? super String>>> subscribers = new ConcurrentHashMap<>();

        @Override
        public AutoCloseable subscribe(String partition, Consumer<? super String> sink) {
            List<Consumer<? super String>> listening = subscribers.computeIfAbsent(partition, _ -> new CopyOnWriteArrayList<>());
            listening.add(sink);
            return () -> listening.remove(sink);
        }

        void publish(String... messages) {
            for (String message : messages) {
                subscribers.getOrDefault("0", List.of()).forEach(sink -> sink.accept(message));
            }
        }

        int listeners() {
            return subscribers.getOrDefault("0", List.of()).size();
        }
    }

    private final Broadcast broadcast = new Broadcast();
    private final List<AutoCloseable> closing = new ArrayList<>();

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable closeable : closing.reversed()) {
            closeable.close();
        }
    }

    private LiveBridge<String> bridge(LiveBridge.Builder<String> builder) throws Exception {
        LiveBridge<String> bridge = builder.build();
        bridge.open();
        closing.add(bridge::close);
        return bridge;
    }

    private LiveBridge<String> bridge() throws Exception {
        return bridge(LiveBridge.builder(broadcast).waitTime(Duration.ofMillis(30)));
    }

    private static List<String> entries(Page<String, String> page) {
        return page.entries();
    }

    @Test
    void a_node_listens_once_it_reads_and_hands_over_in_order() throws Exception {
        LiveBridge<String> bridge = bridge();
        broadcast.publish("before anyone listens");
        Page<String, String> nothing = bridge.read("0", "", 10);
        assertThat(nothing.entries()).isEmpty();
        assertThat(nothing.next()).isEmpty();
        assertThat(bridge.listening()).containsExactly("0");
        broadcast.publish("a", "b", "c");
        Page<String, String> first = bridge.read("0", "", 2);
        assertThat(entries(first)).containsExactly("a", "b");
        assertThat(first.hasMore()).isTrue();
        Page<String, String> second = bridge.read("0", first.next(), 10);
        assertThat(entries(second)).containsExactly("c");
        assertThat(second.hasMore()).isFalse();
        assertThat(bridge.read("0", second.next(), 10).entries()).isEmpty();
    }

    @Test
    void a_page_whose_commit_failed_is_handed_over_again() throws Exception {
        LiveBridge<String> bridge = bridge();
        bridge.read("0", "", 10);
        broadcast.publish("a", "b");
        Page<String, String> first = bridge.read("0", "", 10);
        assertThat(bridge.read("0", "", 10).entries()).isEqualTo(first.entries());
        Page<String, String> committed = bridge.read("0", first.next(), 10);
        assertThat(committed.entries()).isEmpty();
        broadcast.publish("c");
        assertThat(entries(bridge.read("0", first.next(), 10))).containsExactly("c");
        assertThat(entries(bridge.read("0", first.next(), 10))).as("still not committed").containsExactly("c");
        assertThat(bridge.dropped()).isZero();
    }

    @Test
    void a_node_leaves_a_partition_another_node_handed_over_from_lately() throws Exception {
        LiveBridge<String> bridge = bridge();
        bridge.read("0", "", 10);
        broadcast.publish("handed over by the other node");
        String recent = "other:3:" + System.currentTimeMillis();
        assertThat(bridge.read("0", recent, 10)).isEqualTo(Page.empty(recent));
        assertThat(broadcast.listeners()).as("it stopped listening").isZero();
        assertThat(bridge.dropped()).isOne();
        assertThat(bridge.read("0", recent, 10).entries()).isEmpty();
        assertThat(broadcast.listeners()).as("nor listens again").isZero();
        String ahead = "other:3:" + (System.currentTimeMillis() + 2000);
        assertThat(bridge.read("0", ahead, 10)).as("written by a clock a little ahead").isEqualTo(Page.empty(ahead));
        assertThat(broadcast.listeners()).isZero();
    }

    @Test
    void a_node_takes_over_a_partition_whose_cursor_was_still_and_throws_away_what_it_had() throws Exception {
        LiveBridge<String> bridge = bridge();
        bridge.read("0", "", 10);
        broadcast.publish("maybe handed over elsewhere", "this too");
        String still = "other:7:" + (System.currentTimeMillis() - Duration.ofMinutes(5).toMillis());
        assertThat(bridge.read("0", still, 10).entries()).isEmpty();
        assertThat(bridge.dropped()).isEqualTo(2);
        broadcast.publish("new");
        Page<String, String> page = bridge.read("0", still, 10);
        assertThat(entries(page)).containsExactly("new");
        assertThat(bridge.read("0", still, 10).entries()).as("its commit failed").isEqualTo(page.entries());
        assertThat(bridge.read("0", "typed by an operator", 10).entries()).as("a cursor of no node is taken over too").isEmpty();
        String farAhead = "other:9:" + (System.currentTimeMillis() + Duration.ofMinutes(5).toMillis());
        assertThat(bridge.read("0", farAhead, 10).entries()).as("written by a clock far ahead").isEmpty();
        assertThat(broadcast.listeners()).isOne();
    }

    @Test
    void a_reset_hands_over_only_what_arrives_after() throws Exception {
        LiveBridge<String> bridge = bridge();
        bridge.read("0", "", 10);
        broadcast.publish("a");
        Page<String, String> first = bridge.read("0", "", 10);
        broadcast.publish("b");
        Page<String, String> second = bridge.read("0", first.next(), 10);
        assertThat(entries(second)).containsExactly("b");
        assertThat(bridge.read("0", "", 10).entries()).as("b was handed over before an operator reset the feed").isEmpty();
        broadcast.publish("c");
        assertThat(entries(bridge.read("0", "", 10))).containsExactly("c");
    }

    @Test
    void a_full_buffer_drops_the_oldest() throws Exception {
        LiveBridge<String> bridge = bridge(LiveBridge.builder(broadcast).buffer(3).waitTime(Duration.ZERO));
        bridge.read("0", "", 10);
        broadcast.publish("1", "2", "3", "4", "5");
        assertThat(entries(bridge.read("0", "", 10))).containsExactly("3", "4", "5");
        assertThat(bridge.dropped()).isEqualTo(2);
    }

    @Test
    void a_partition_not_read_is_no_longer_listened_to() throws Exception {
        LiveBridge<String> bridge = bridge(LiveBridge.builder(broadcast).waitTime(Duration.ofMillis(5)).takeoverAfter(Duration.ofMillis(50))
            .idleTimeout(Duration.ofMillis(100)));
        bridge.read("0", "", 10);
        broadcast.publish("lost when it stops");
        assertThat(broadcast.listeners()).isOne();
        await("the listening to stop", () -> broadcast.listeners() == 0);
        assertThat(bridge.listening()).isEmpty();
        assertThat(bridge.dropped()).isOne();
        bridge.read("0", "", 10);
        assertThat(broadcast.listeners()).as("a read listens again").isOne();
    }

    @Test
    void closing_stops_listening_and_settings_are_checked() throws Exception {
        LiveBridge<String> bridge = LiveBridge.builder(broadcast).waitTime(Duration.ZERO).build();
        bridge.open();
        bridge.open();
        bridge.read("0", "", 1);
        bridge.close();
        assertThat(broadcast.listeners()).as("another engine still has it open").isOne();
        bridge.close();
        assertThat(broadcast.listeners()).isZero();
        assertThatThrownBy(() -> LiveBridge.builder(broadcast).buffer(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LiveBridge.builder(broadcast).waitTime(Duration.ofSeconds(5)).takeoverAfter(Duration.ofSeconds(5)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> LiveBridge.builder(broadcast).takeoverAfter(Duration.ofMinutes(2)).idleTimeout(Duration.ofMinutes(1)).build())
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void across_nodes_one_listens_and_nothing_is_handed_over_twice() throws Exception {
        InMemoryTaskStore store = new InMemoryTaskStore();
        List<String> pushed = new CopyOnWriteArrayList<>();
        LiveBridge<String> first = liveBridge();
        LiveBridge<String> second = liveBridge();
        TaskEngine one = node(store, "one", first, pushed);
        TaskEngine two = node(store, "two", second, pushed);
        publishUntil("a node to hand over", "w", () -> !pushed.isEmpty() && broadcast.listeners() == 1);
        publish("m", 0, 30);
        await("what was published to be pushed", () -> pushed.containsAll(range("m", 0, 30)));

        LiveBridge<String> reading = first.listening().isEmpty() ? second : first;
        (reading == first ? one : two).close();
        LiveBridge<String> other = reading == first ? second : first;
        publishUntil("the other node to take over", "x", () -> !other.listening().isEmpty() && pushed.stream().anyMatch(m -> m.startsWith("x")));
        publish("m", 30, 60);
        await("what was published since to be pushed", () -> pushed.containsAll(range("m", 30, 60)));
        assertThat(pushed).doesNotHaveDuplicates();
        assertThat(broadcast.listeners()).isOne();
    }

    private LiveBridge<String> liveBridge() {
        return LiveBridge.builder(broadcast).waitTime(Duration.ofMillis(20)).takeoverAfter(Duration.ofMillis(300)).build();
    }

    private void publish(String prefix, int from, int to) throws InterruptedException {
        for (String message : range(prefix, from, to)) {
            broadcast.publish(message);
            Thread.sleep(2);
        }
    }

    private void publishUntil(String what, String prefix, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        for (int i = 0; !condition.getAsBoolean(); i++) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            broadcast.publish(prefix + i);
            Thread.sleep(20);
        }
    }

    private static List<String> range(String prefix, int from, int to) {
        return IntStream.range(from, to).mapToObj(i -> prefix + i).toList();
    }

    private TaskEngine node(InMemoryTaskStore store, String node, LiveBridge<String> bridge, List<String> pushed) {
        TaskEngine engine = TaskEngine.builder()
            .store(store)
            .node(node)
            // Delayed polls are promoted by the leader, which the other node becomes at its next heartbeat.
            .globals(globals -> globals.heartbeat(Duration.ofMillis(100), Duration.ofMinutes(10))
                .housekeeping(housekeeping -> housekeeping.promoteEvery(Duration.ofMillis(20))))
            .configure("ticks", tasks -> tasks.eachTask(TICKS, task -> pushed.add(task.payload())))
            .extension(Feeds.of(Feed.builder("ticks", bridge).into(TICKS, tick -> Creation.of("ticks", tick))
                .pollInterval(Duration.ofMillis(10)).build()))
            .build()
            .start();
        closing.add(engine);
        return engine;
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }
}
