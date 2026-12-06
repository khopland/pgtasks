package io.github.khopland.pgtasks.feed.test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.source.AckSource;
import io.github.khopland.pgtasks.feed.source.Delivery;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What every {@link AckSource} must do for pgtasks to receive from it: extend this in a test of
 * your source, with a fresh, empty queue per test whose visibility timeout is short (a few
 * seconds, said by {@link #redelivery}), a way to send messages to it, and an id per message that
 * stays the same when it is received again.
 *
 * @param <E> a message
 * @param <R> its receipt
 */
public abstract class AckSourceTck<E, R> {

    private static final TopicRef<String> RECEIVED = TopicRef.of("tck-received", String.class);

    private @Nullable AckSource<E, R> source;

    /** A queue of its own, empty, with a short visibility timeout: one per test. Opened before the test and closed after. */
    protected abstract AckSource<E, R> newSource() throws Exception;

    /** Sends {@code count} messages to the source's queue, and says their ids. */
    protected abstract List<String> send(AckSource<E, R> source, int count) throws Exception;

    /** The id of a message, as {@link #send} said it, the same each time it is received. */
    protected abstract String id(E entry);

    /** How long a received message stays hidden unless acknowledged or given back: the queue's visibility timeout. */
    protected abstract Duration redelivery();

    /** How long a sent message may take to be received. A second unless overridden. */
    protected Duration patience() {
        return Duration.ofSeconds(1);
    }

    @BeforeEach
    final void openSource() throws Exception {
        source = newSource();
        source.open();
    }

    @AfterEach
    final void closeSource() throws Exception {
        if (source != null) {
            source.close();
        }
    }

    /** The source under test. */
    protected final AckSource<E, R> source() {
        return Objects.requireNonNull(source, "source");
    }

    private String lane() throws Exception {
        return source().partitions().getFirst();
    }

    @Test
    void its_lanes_are_named_as_feeds_need() throws Exception {
        List<String> lanes = source().partitions();
        assertThat(lanes).isNotEmpty().doesNotHaveDuplicates();
        assertThat(lanes).allSatisfy(lane -> assertThat(lane).isNotBlank().hasSizeLessThanOrEqualTo(Feed.MAX_PARTITION_LENGTH).doesNotStartWith("~"));
    }

    @Test
    void what_is_sent_is_received_and_acknowledging_deletes_it() throws Exception {
        List<String> sent = send(source(), 12);
        List<Delivery<E, R>> received = receive(Set.copyOf(sent), patience());
        assertThat(ids(received)).containsExactlyInAnyOrderElementsOf(sent);
        source().ack(lane(), receipts(received));
        Thread.sleep(redelivery().plusMillis(500).toMillis());
        assertThat(ids(receiveFor(patience()))).as("nothing comes back once acknowledged").isEmpty();
    }

    @Test
    void a_received_message_is_hidden_until_it_is_acknowledged() throws Exception {
        List<String> sent = send(source(), 5);
        List<Delivery<E, R>> received = receive(Set.copyOf(sent), patience());
        assertThat(ids(received)).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(ids(receiveFor(Duration.ofMillis(Math.min(500, redelivery().toMillis() / 2))))).as("received again while hidden").isEmpty();
        source().ack(lane(), receipts(received));
    }

    @Test
    void a_message_given_back_is_received_again_with_the_same_id() throws Exception {
        List<String> sent = send(source(), 4);
        List<Delivery<E, R>> received = receive(Set.copyOf(sent), patience());
        source().nack(lane(), receipts(received));
        List<Delivery<E, R>> again = receive(Set.copyOf(sent), redelivery().plus(patience()));
        assertThat(ids(again)).containsExactlyInAnyOrderElementsOf(sent);
        source().ack(lane(), receipts(again));
    }

    @Test
    void a_message_not_acknowledged_comes_back_after_the_timeout() throws Exception {
        List<String> sent = send(source(), 3);
        receive(Set.copyOf(sent), patience());
        List<Delivery<E, R>> again = receive(Set.copyOf(sent), redelivery().plus(patience()).plus(patience()));
        assertThat(ids(again)).containsExactlyInAnyOrderElementsOf(sent);
        source().ack(lane(), receipts(again));
    }

    @Test
    void feeds_hand_every_message_over_once_when_a_commit_is_lost() throws Exception {
        List<String> sent = send(source(), 30);
        List<String> pushed = new CopyOnWriteArrayList<>();
        Feed<E, R> feed = Feed.builder("tck", source())
            .into(RECEIVED, entry -> Creation.of(id(entry), id(entry)).withDedupKey(id(entry)))
            .pageSize(7)
            .pollInterval(Duration.ofMillis(20))
            .build();
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("tck", tasks -> tasks.eachTask(RECEIVED, task -> pushed.add(task.payload())))
                .extension(Feeds.of(feed))
                .build()) {
            TaskTester tester = TaskTester.of(engine);
            tester.deliverTwice(feed.topic());
            engine.start();
            long deadline = System.nanoTime() + redelivery().plus(patience()).plusSeconds(20).toNanos();
            while (new HashSet<>(pushed).size() < sent.size() && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            tester.awaitIdle();
        }
        assertThat(pushed).containsExactlyInAnyOrderElementsOf(sent);
        Thread.sleep(redelivery().plusMillis(500).toMillis());
        assertThat(ids(receiveFor(patience()))).as("everything handed over was acknowledged").isEmpty();
    }

    /** Receives on every lane until these ids came, or the time is up. */
    private List<Delivery<E, R>> receive(Set<String> expected, Duration within) throws Exception {
        List<Delivery<E, R>> received = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        long deadline = System.nanoTime() + within.toNanos();
        while (!seen.containsAll(expected) && System.nanoTime() < deadline) {
            for (String lane : source().partitions()) {
                for (Delivery<E, R> delivery : source().receive(lane, 10)) {
                    received.add(delivery);
                    seen.add(id(delivery.entry()));
                }
            }
            if (!seen.containsAll(expected)) {
                Thread.sleep(20);
            }
        }
        return received;
    }

    private List<Delivery<E, R>> receiveFor(Duration duration) throws Exception {
        List<Delivery<E, R>> received = new ArrayList<>();
        long deadline = System.nanoTime() + duration.toNanos();
        do {
            for (String lane : source().partitions()) {
                received.addAll(source().receive(lane, 10));
            }
            Thread.sleep(20);
        } while (System.nanoTime() < deadline);
        return received;
    }

    private List<String> ids(List<Delivery<E, R>> deliveries) {
        return deliveries.stream().map(delivery -> id(delivery.entry())).toList();
    }

    private List<R> receipts(List<Delivery<E, R>> deliveries) {
        return deliveries.stream().map(Delivery::receipt).toList();
    }
}
