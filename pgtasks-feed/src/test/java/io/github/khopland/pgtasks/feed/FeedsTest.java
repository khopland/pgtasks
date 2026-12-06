package io.github.khopland.pgtasks.feed;

import java.time.Duration;
import java.util.ArrayList;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.Work;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.FeedSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Feeds read by one or several nodes on one store, in memory and on Postgres. */
class FeedsTest {

    private static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);
    private static final String P = FeedSource.SINGLE;

    private final List<TaskEngine> engines = new ArrayList<>();
    private final List<String> received = new CopyOnWriteArrayList<>();
    /** What replays pushed again, as {@code <entry>@<replay>}; not in {@link #received}. */
    private final List<String> replayed = new CopyOnWriteArrayList<>();
    private boolean manualClock;

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private static Feed<String, Long> feed(ListSource source, int pageSize) {
        return Feed.builder("orders", source)
            .into(EVENTS, entry -> Creation.of(entry.substring(0, entry.indexOf(':')), entry))
            .pageSize(pageSize)
            .pollInterval(Duration.ofMillis(50))
            .build();
    }

    private TaskEngine start(TaskStore store, String node, Feeds feeds) {
        manualClock = store.clock() instanceof ManualClock;
        TaskEngine engine = TaskEngine.builder()
            .store(store)
            .node(node)
            // Handled in the order they were pushed, per partition, on whichever node.
            .configure("events", tasks -> tasks.eachTask(EVENTS, this::handle,
                options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER)))
            .extension(feeds)
            .set(Feeds.KEEPER_INTERVAL, Duration.ofMillis(100))
            .build()
            .start();
        engines.add(engine);
        return engine;
    }

    private void handle(Work<String> task) {
        Optional<String> replay = task.task().header(Feeds.REPLAY_HEADER);
        if (replay.isPresent()) {
            replayed.add(task.payload() + "@" + replay.get());
        } else {
            received.add(task.payload());
        }
    }

    /** Waits, moving a manual clock along as real time passes, so polls that wait come due. */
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

    private static List<String> range(String partition, int from, int to) {
        return IntStream.range(from, to).mapToObj(i -> partition + ":" + i).toList();
    }

    private static PartitionStatus status(Feeds feeds, String partition) {
        return feeds.status("orders").stream().filter(status -> status.partition().equals(partition)).findFirst().orElseThrow();
    }

    @EveryStore
    void a_feed_is_read_in_order_page_by_page_and_its_cursor_moves_with_the_pushes(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 250);
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);

        await("every entry", () -> received.size() >= 250);
        await("the cursor at the end", () -> "250".equals(status(feeds, P).cursor()));
        assertThat(received).containsExactlyElementsOf(range(P, 0, 250));

        source.append(P, 3);
        await("the new entries", () -> received.size() >= 253);
        settle();
        assertThat(received).containsExactlyElementsOf(range(P, 0, 253));
        assertThat(status(feeds, P).cursor()).isEqualTo("253");
        assertThat(status(feeds, P).poll()).as("one poll, waiting or reading").isIn(QueueState.SCHEDULED, QueueState.READY, QueueState.ACTIVE);
    }

    @EveryStore
    void nodes_share_the_partitions_and_never_read_one_twice_at_once(TaskStore store) throws Exception {
        List<String> partitions = List.of("a", "b", "c", "d");
        ListSource source = new ListSource(partitions.toArray(String[]::new));
        source.slowReads(5);
        Feeds feeds = Feeds.of(feed(source, 7));
        start(store, "node-a", feeds);
        start(store, "node-b", feeds);
        start(store, "node-c", feeds);

        for (int round = 0; round < 5; round++) {
            partitions.forEach(partition -> source.append(partition, 20));
            pause(30);
        }
        await("every entry", () -> received.size() >= 400);
        settle();
        // Not awaitIdle: the feed's own topic comes due every 50 ms on each node, so with a real
        // clock and a slow runner a whole round of three nodes may never come out empty.
        await("every event task finished", () -> TaskTester.of(engines).counts(EVENTS).total() == 0);

        assertThat(source.overlapped).as("two reads of one partition at once").isFalse();
        assertThat(received).hasSize(400).doesNotHaveDuplicates();
        for (String partition : partitions) {
            assertThat(received.stream().filter(entry -> entry.startsWith(partition + ":")).toList())
                .as("partition %s in order", partition).containsExactlyElementsOf(range(partition, 0, 100));
        }
    }

    @EveryStore
    void a_lost_commit_moves_neither_the_cursor_nor_the_pushes(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 10);
        Feeds feeds = Feeds.of(feed(source, 100));
        Feed<?, ?> orders = feeds.feed("orders").orElseThrow();
        TaskEngine engine = TaskEngine.builder()
            .store(store)
            .configure("events", tasks -> tasks.eachTask(EVENTS, task -> received.add(task.payload())))
            .extension(feeds)
            .build();
        engines.add(engine);
        manualClock = store.clock() instanceof ManualClock;
        TaskTester tester = TaskTester.of(engine);
        tester.deliverTwice(orders.topic());
        engine.start();

        await("the entries", () -> received.size() >= 10);
        settle();
        assertThat(received).containsExactlyElementsOf(range(P, 0, 10));
        assertThat(source.reads.get()).as("the page whose commit was lost was read again").isGreaterThanOrEqualTo(2);
        assertThat(status(feeds, P).cursor()).isEqualTo("10");
    }

    @EveryStore
    void a_seek_during_a_read_throws_the_page_away_and_reads_from_the_new_cursor(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 10);
        ListSource.Hold hold = source.holdNextRead();
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);

        hold.awaitReading();
        feeds.seek("orders", P, "7");
        hold.release();

        await("the entries from the new cursor", () -> received.size() >= 3);
        await("the cursor at the end", () -> "10".equals(status(feeds, P).cursor()));
        settle();
        assertThat(received).as("nothing of the page read from 0").containsExactlyElementsOf(range(P, 7, 10));
    }

    @EveryStore
    void a_paused_partition_is_read_again_only_once_resumed(TaskStore store) throws Exception {
        ListSource source = new ListSource("a", "b");
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("both partitions polled", () -> feeds.status("orders").size() == 2);

        feeds.pause("orders", "a");
        source.append("a", 5);
        source.append("b", 5);
        await("partition b", () -> received.size() >= 5);
        await("partition a's poll to suspend", () -> status(feeds, "a").poll() == QueueState.SUSPENDED);
        assertThat(received).containsExactlyElementsOf(range("b", 0, 5));
        assertThat(status(feeds, "a").paused()).isTrue();
        assertThat(status(feeds, "a").cursor()).isNull();

        feeds.resume("orders", "a");
        await("partition a", () -> received.size() >= 10);
        assertThat(received.subList(5, 10)).containsExactlyElementsOf(range("a", 0, 5));
        assertThat(status(feeds, "a").paused()).isFalse();
    }

    @EveryStore
    void a_whole_feed_pauses_with_its_topic(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("the partition polled", () -> !feeds.status("orders").isEmpty());

        assertThat(feeds.pause("orders")).isTrue();
        source.append(P, 4);
        settle();
        assertThat(received).isEmpty();
        assertThat(status(feeds, P).feedPaused()).isTrue();

        assertThat(feeds.resume("orders")).isTrue();
        await("the entries", () -> received.size() >= 4);
    }

    @EveryStore
    void reset_to_the_beginning_reads_again_and_skip_to_latest_skips(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 5);
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("the entries", () -> received.size() >= 5);
        await("the cursor at the end", () -> "5".equals(status(feeds, P).cursor()));

        feeds.resetToBeginning("orders", P);
        await("the entries again", () -> received.size() >= 10);
        assertThat(received.subList(5, 10)).containsExactlyElementsOf(range(P, 0, 5));
        await("the cursor at the end again", () -> "5".equals(status(feeds, P).cursor()));

        feeds.pause("orders", P);
        source.append(P, 5);
        feeds.resetToLatest("orders", P);
        assertThat(status(feeds, P).cursor()).isEqualTo("10");
        feeds.resume("orders", P);
        source.append(P, 2);
        await("only what came after", () -> received.size() >= 12);
        settle();
        assertThat(received.subList(10, received.size())).containsExactlyElementsOf(range(P, 10, 12));
    }

    @EveryStore
    void the_keeper_picks_up_partitions_a_source_adds(TaskStore store) throws Exception {
        ListSource source = new ListSource("a");
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("partition a", () -> feeds.status("orders").size() == 1);

        source.add("b");
        source.append("b", 3);
        await("partition b's entries", () -> received.size() >= 3);
        assertThat(received).containsExactlyElementsOf(range("b", 0, 3));
        assertThat(feeds.status("orders")).extracting(PartitionStatus::partition).containsExactly("a", "b");
    }

    @Test
    void a_seek_must_be_a_cursor_the_source_can_read() throws Exception {
        TaskStore store = new InMemoryTaskStore();
        Feeds feeds = Feeds.of(feed(new ListSource(P), 100));
        start(store, "node-a", feeds);
        assertThatThrownBy(() -> feeds.seek("orders", P, "not a number")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> feeds.seek("other", P, "1")).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("no feed named 'other'");
    }

    /** A source that can't be opened fails the start, and the sources opened before it are closed again. */
    @Test
    void a_start_that_fails_closes_the_sources_it_opened() {
        ListSource list = new ListSource(P);
        List<String> calls = new CopyOnWriteArrayList<>();
        CursorSource<String, Long> tracked = new CursorSource<>() {
            @Override
            public void open() {
                calls.add("open");
            }

            @Override
            public void close() {
                calls.add("close");
            }

            @Override
            public CursorCodec<Long> cursors() {
                return list.cursors();
            }

            @Override
            public Long beginning(String partition) {
                return 0L;
            }

            @Override
            public Page<String, Long> read(String partition, Long cursor, int max) throws Exception {
                return list.read(partition, cursor, max);
            }
        };
        CursorSource<String, Long> broken = new CursorSource<>() {
            @Override
            public void open() {
                throw new IllegalStateException("no credentials");
            }

            @Override
            public CursorCodec<Long> cursors() {
                return list.cursors();
            }

            @Override
            public Long beginning(String partition) {
                return 0L;
            }

            @Override
            public Page<String, Long> read(String partition, Long cursor, int max) throws Exception {
                return list.read(partition, cursor, max);
            }
        };
        Feeds feeds = Feeds.of(
            Feed.builder("tracked", tracked).into(EVENTS, entry -> Creation.of("x", entry)).build(),
            Feed.builder("broken", broken).into(EVENTS, entry -> Creation.of("x", entry)).build());

        assertThatThrownBy(() -> start(new InMemoryTaskStore(), "node-a", feeds)).hasMessageContaining("no credentials");
        assertThat(calls).containsExactly("open", "close");
    }

    @Test
    void feeds_are_named_for_good() {
        ListSource source = new ListSource(P);
        assertThatThrownBy(() -> Feed.builder("Orders", source)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Feed.builder("orders", source).build()).isInstanceOf(IllegalStateException.class).hasMessageContaining("into(...)");
        assertThatThrownBy(() -> Feeds.of(feed(source, 1), feed(source, 2))).isInstanceOf(IllegalArgumentException.class);
    }

    @EveryStore
    void a_replay_reads_a_range_again_beside_the_live_reading(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 10);
        Feeds feeds = Feeds.of(feed(source, 2));
        start(store, "node-a", feeds);
        await("the entries", () -> received.size() >= 10);

        String id = feeds.replay("orders", P, "2", "7");
        source.append(P, 3);
        await("the replayed entries", () -> replayed.size() >= 5);
        await("the live entries", () -> received.size() >= 13);
        await("the replay to end", () -> feeds.replays("orders").isEmpty());
        settle();

        assertThat(replayed).containsExactlyElementsOf(range(P, 2, 7).stream().map(entry -> entry + "@" + id).toList());
        assertThat(received).as("the live reading went on, once").containsExactlyElementsOf(range(P, 0, 13));
        assertThat(status(feeds, P).cursor()).isEqualTo("13");
        assertThat(feeds.history("orders")).extracting(FeedAction::action).as("in any order: a manual clock can give both one instant")
            .contains("replay", "replay finished");
    }

    @EveryStore
    void times_find_cursors_for_seeks_and_replays(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 10);
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("the entries", () -> received.size() >= 10);

        String id = feeds.replay("orders", P, ListSource.EPOCH.plusSeconds(3), ListSource.EPOCH.plusSeconds(6));
        await("the replayed entries", () -> replayed.size() >= 3);
        await("the replay to end", () -> feeds.replays("orders").isEmpty());
        assertThat(replayed).containsExactlyElementsOf(range(P, 3, 6).stream().map(entry -> entry + "@" + id).toList());

        feeds.seekToTime("orders", P, ListSource.EPOCH.plusSeconds(8));
        await("the entries from 8 again", () -> received.size() >= 12);
        settle();
        assertThat(received.subList(10, received.size())).containsExactlyElementsOf(range(P, 8, 10));
        assertThat(feeds.history("orders").getFirst().action()).isEqualTo("seek");
        assertThat(feeds.history("orders").getFirst().detail()).isEqualTo("10 -> 8");
    }

    @EveryStore
    void a_feed_seeks_every_partition_to_a_time_together(TaskStore store) throws Exception {
        ListSource source = new ListSource("a", "b");
        source.append("a", 10);
        source.append("b", 6);
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("the entries", () -> received.size() >= 16);

        feeds.seekToTime("orders", ListSource.EPOCH.plusSeconds(4));
        await("the entries from 4 again", () -> received.size() >= 24);
        settle();
        assertThat(received.subList(16, received.size())).containsExactlyInAnyOrderElementsOf(
            Stream.concat(range("a", 4, 10).stream(), range("b", 4, 6).stream()).toList());
        assertThat(status(feeds, "a").cursor()).isEqualTo("10");
        assertThat(status(feeds, "b").cursor()).isEqualTo("6");
        FeedAction seek = feeds.history("orders").getFirst();
        assertThat(seek.action()).isEqualTo("seek feed");
        assertThat(seek.partition()).isEmpty();
        assertThat(seek.detail()).isEqualTo(ListSource.EPOCH.plusSeconds(4) + ": 2 partitions");
    }

    @EveryStore
    void a_cancelled_replay_reads_no_more(TaskStore store) throws Exception {
        ListSource source = new ListSource(P);
        source.append(P, 3);
        Feeds feeds = Feeds.of(feed(source, 100));
        start(store, "node-a", feeds);
        await("the entries", () -> received.size() >= 3);

        String id = feeds.replay("orders", P, "0", "20");
        await("what there is to replay", () -> replayed.size() >= 3);
        await("the replay to wait for more", () -> feeds.replays("orders").stream().anyMatch(replay -> replay.cursor().equals("3")));
        assertThat(feeds.cancelReplay("orders", id)).isTrue();
        assertThat(feeds.cancelReplay("orders", id)).isFalse();
        source.append(P, 5);
        await("the live entries", () -> received.size() >= 8);
        settle();
        assertThat(replayed).hasSize(3);
        assertThat(feeds.replays("orders")).isEmpty();
        assertThat(feeds.history("orders")).extracting(FeedAction::action).as("in any order: a manual clock can give both one instant")
            .contains("replay", "replay cancelled");
    }

    @Test
    void a_replay_needs_a_bounded_source_and_an_end_after_its_start() throws Exception {
        ListSource list = new ListSource(P);
        CursorSource<String, Long> unbounded = new CursorSource<>() {
            @Override
            public CursorCodec<Long> cursors() {
                return list.cursors();
            }

            @Override
            public Long beginning(String partition) {
                return 0L;
            }

            @Override
            public Page<String, Long> read(String partition, Long cursor, int max) throws Exception {
                return list.read(partition, cursor, max);
            }
        };
        Feeds plain = Feeds.of(Feed.builder("plain", unbounded).into(EVENTS, entry -> Creation.of("x", entry)).build(), feed(list, 10));
        start(new InMemoryTaskStore(), "node-a", plain);
        assertThatThrownBy(() -> plain.replay("plain", P, "0", "1")).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> plain.seekToTime("plain", P, Instant.now())).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> plain.seekToTime("plain", Instant.now())).isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> plain.replay("orders", P, "5", "1")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Feed.checkPartition("~replay/x")).isInstanceOf(IllegalArgumentException.class);
    }
}
