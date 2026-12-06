package io.github.khopland.pgtasks.feed.kafka;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.PartitionStatus;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Engines on two nodes read a Kafka topic through a feed. */
class KafkaFeedTest {

    private static final TopicRef<String> RECORDS = TopicRef.of("records", String.class);

    private final List<TaskEngine> engines = new ArrayList<>();
    private final List<String> received = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void startBroker() throws Exception {
        Broker.start();
    }

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private Feeds start(String topic) {
        Feed<ConsumerRecord<String, String>, Long> feed = Feed.builder("records", Broker.source(topic).pollTimeout(Duration.ofMillis(100)).build())
            .into(RECORDS, record -> Creation.of(record.key(), record.value()))
            .pageSize(25)
            .pollInterval(Duration.ofMillis(50))
            .build();
        Feeds feeds = Feeds.of(feed);
        InMemoryTaskStore store = new InMemoryTaskStore();
        for (String node : List.of("node-a", "node-b")) {
            TaskEngine engine = TaskEngine.builder()
                .store(store)
                .node(node)
                .configure("records", tasks -> tasks.eachTask(RECORDS, task -> received.add(task.payload())))
                .extension(feeds)
                .set(Feeds.KEEPER_INTERVAL, Duration.ofMillis(200))
                .build();
            engines.add(engine.start());
        }
        return feeds;
    }

    private static List<String> values(String prefix, int count) {
        return IntStream.range(0, count).mapToObj(i -> prefix + i).toList();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    @Test
    void two_nodes_read_every_partition_once_and_pick_up_new_ones() throws Exception {
        String topic = Broker.topic("feed", 3);
        List<String> sent = new ArrayList<>();
        for (int partition = 0; partition < 3; partition++) {
            List<String> values = values("p" + partition + "-", 60);
            Broker.send(topic, partition, values);
            sent.addAll(values);
        }
        Feeds feeds = start(topic);
        await("every record", () -> received.size() >= sent.size());

        Broker.grow(topic, 4);
        List<String> added = values("p3-", 20);
        await("the new partition", () -> feeds.status("records").size() == 4);
        Broker.send(topic, 3, added);
        sent.addAll(added);
        await("the new partition's records", () -> received.size() >= sent.size());
        Thread.sleep(300);

        assertThat(received).containsExactlyInAnyOrderElementsOf(sent);
        assertThat(feeds.status("records")).extracting(PartitionStatus::partition).containsExactly("0", "1", "2", "3");
        assertThat(feeds.status("records")).filteredOn(status -> status.partition().equals("0"))
            .singleElement().satisfies(status -> assertThat(status.cursor()).isEqualTo("60"));
        assertThat(feeds.status("records")).extracting(PartitionStatus::lag).containsOnly(0L);

        feeds.pause("records", "0");
        List<String> waiting = values("p0-", 67).subList(60, 67);
        Broker.send(topic, 0, waiting);
        sent.addAll(waiting);
        assertThat(status(feeds, "0").lag()).as("records sent to a paused partition").isEqualTo(7L);
        feeds.resume("records", "0");
        await("the paused partition's records", () -> received.size() >= sent.size() && Long.valueOf(0).equals(status(feeds, "0").lag()));
        assertThat(received).containsExactlyInAnyOrderElementsOf(sent);
    }

    private static PartitionStatus status(Feeds feeds, String partition) {
        return feeds.status("records").stream().filter(status -> status.partition().equals(partition)).findFirst().orElseThrow();
    }

    @Test
    void a_part_is_replayed_and_a_partition_sought_by_time() throws Exception {
        String topic = Broker.topic("replay", 1);
        Broker.send(topic, 0, values("old-", 10));
        Thread.sleep(50);
        Instant between = Instant.now();
        Thread.sleep(50);
        Broker.send(topic, 0, values("new-", 5));
        Feeds feeds = start(topic);
        await("every record", () -> received.size() >= 15);

        feeds.replay("records", "0", "2", "5");
        await("the replay", () -> received.size() >= 18);
        Thread.sleep(300);
        assertThat(received).containsExactlyInAnyOrderElementsOf(concat(values("old-", 10), values("new-", 5), List.of("old-2", "old-3", "old-4")));

        received.clear();
        feeds.seekToTime("records", "0", between);
        await("the records after the time", () -> received.size() >= 5);
        Thread.sleep(300);
        assertThat(received).containsExactlyInAnyOrderElementsOf(values("new-", 5));
    }

    @SafeVarargs
    private static List<String> concat(List<String>... lists) {
        List<String> all = new ArrayList<>();
        for (List<String> list : lists) {
            all.addAll(list);
        }
        return all;
    }
}
