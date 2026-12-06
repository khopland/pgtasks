package io.github.khopland.pgtasks.feed;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Feeds whose broker keeps the position: received, handed over, acknowledged after the commit. */
class FeedsAckTest {

    private static final TopicRef<String> MESSAGES = TopicRef.of("messages", String.class);

    private final List<TaskEngine> engines = new ArrayList<>();
    private final List<String> received = new CopyOnWriteArrayList<>();
    private boolean manualClock;

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private static Feed<String, String> feed(ListQueue queue, Routing<String> routing) {
        return Feed.builder("queue", queue)
            .routing(routing, MESSAGES)
            .pageSize(10)
            .pollInterval(Duration.ofMillis(50))
            .build();
    }

    private static Feed<String, String> feed(ListQueue queue) {
        return feed(queue, (message, out) -> out.push(MESSAGES, Creation.of(message, message).withDedupKey(message)));
    }

    private TaskEngine start(TaskStore store, String node, Feeds feeds, boolean twice) {
        manualClock = store.clock() instanceof ManualClock;
        TaskEngine engine = TaskEngine.builder()
            .store(store)
            .node(node)
            .configure("messages", tasks -> tasks.eachTask(MESSAGES, task -> received.add(task.payload())))
            .extension(feeds)
            .set(Feeds.KEEPER_INTERVAL, Duration.ofMillis(100))
            .build();
        engines.add(engine);
        if (twice) {
            TaskTester.of(engine).deliverTwice(feeds.feeds().getFirst().topic());
        }
        return engine.start();
    }

    private void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            pause(20);
        }
    }

    private void pause(long millis) throws InterruptedException {
        Thread.sleep(millis);
        if (manualClock && !engines.isEmpty()) {
            TaskTester.of(engines).advance(Duration.ofMillis(Math.max(millis, 50)));
        }
    }

    private void settle() throws InterruptedException {
        for (int i = 0; i < 10; i++) {
            pause(30);
        }
    }

    @EveryStore
    void nodes_hand_every_message_over_and_acknowledge_it_after_the_commit(TaskStore store) throws Exception {
        ListQueue queue = new ListQueue(3, 60_000);
        Feeds feeds = Feeds.of(feed(queue));
        start(store, "node-a", feeds, false);
        start(store, "node-b", feeds, false);
        start(store, "node-c", feeds, false);

        List<String> sent = new ArrayList<>(queue.send("m", 150));
        pause(50);
        sent.addAll(queue.send("n", 50));
        await("every message", () -> received.size() >= 200);
        await("every message acknowledged", () -> queue.size() == 0);
        settle();

        assertThat(received).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(queue.acked.get()).isEqualTo(200);
        assertThat(queue.overlapped).as("two receives on one lane at once").isFalse();
        assertThat(feeds.status("queue")).extracting(PartitionStatus::partition).containsExactly("0", "1", "2");
    }

    @EveryStore
    void a_lost_commit_gives_the_messages_back_and_they_are_handed_over_once(TaskStore store) throws Exception {
        ListQueue queue = new ListQueue(1, 60_000);
        Feeds feeds = Feeds.of(feed(queue));
        // Sent first, so the first poll's completion, the one thrown away, holds messages to give
        // back: one that received nothing has nothing to give back, and its task can go on to
        // read everything with no completion thrown away.
        List<String> sent = queue.send("m", 25);
        start(store, "node-a", feeds, true);

        await("every message acknowledged", () -> queue.size() == 0);
        await("every message", () -> received.size() >= 25);
        settle();

        assertThat(received).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(queue.nacked.get()).as("given back when the commit was lost").isPositive();
        assertThat(queue.acked.get()).isEqualTo(25);
    }

    @EveryStore
    void a_routing_that_fails_gives_the_messages_back(TaskStore store) throws Exception {
        ListQueue queue = new ListQueue(1, 60_000);
        Set<String> failedOnce = ConcurrentHashMap.newKeySet();
        Feeds feeds = Feeds.of(feed(queue, (message, out) -> {
            if (message.equals("m3") && failedOnce.add(message)) {
                throw new IllegalStateException("not yet");
            }
            out.push(MESSAGES, Creation.of(message, message));
        }));
        start(store, "node-a", feeds, false);

        List<String> sent = queue.send("m", 8);
        await("every message acknowledged", () -> queue.size() == 0);
        await("every message", () -> received.size() >= 8);
        settle();
        assertThat(received).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(queue.nacked.get()).isPositive();
    }

    @EveryStore
    void a_paused_lane_receives_nothing_until_resumed(TaskStore store) throws Exception {
        ListQueue queue = new ListQueue(1, 60_000);
        Feeds feeds = Feeds.of(feed(queue));
        start(store, "node-a", feeds, false);
        await("the lane polled", () -> !feeds.status("queue").isEmpty());

        feeds.pause("queue", "0");
        queue.send("m", 5);
        settle();
        await("the lane to suspend", () -> feeds.status("queue").getFirst().poll() == QueueState.SUSPENDED);
        assertThat(received).isEmpty();
        assertThat(queue.size()).isEqualTo(5);

        feeds.resume("queue", "0");
        await("the messages", () -> received.size() >= 5);
        await("every message acknowledged", () -> queue.size() == 0);
    }

    @Test
    void a_feed_its_broker_keeps_can_be_paused_but_not_moved() throws Exception {
        Feeds feeds = Feeds.of(feed(new ListQueue(1, 60_000)));
        start(new InMemoryTaskStore(), "node-a", feeds, false);
        assertThat(feeds.feed("queue").orElseThrow().acknowledged()).isTrue();
        assertThatThrownBy(() -> feeds.seek("queue", "0", "1")).isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("AckSource");
        assertThatThrownBy(() -> feeds.resetToBeginning("queue", "0")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> feeds.replay("queue", "0", "1", "2")).isInstanceOf(UnsupportedOperationException.class);
    }
}
