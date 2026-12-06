package io.github.khopland.pgtasks.feed.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.test.KafkaClusterTestKit;
import org.apache.kafka.common.test.TestKitNodes;

/** A Kafka broker in this JVM, in KRaft mode, for the tests: one node, started once. */
final class Broker {

    private static KafkaClusterTestKit cluster;
    private static Admin admin;
    private static KafkaProducer<String, String> producer;

    private Broker() {
    }

    static synchronized void start() throws Exception {
        if (cluster != null) {
            return;
        }
        cluster = new KafkaClusterTestKit.Builder(new TestKitNodes.Builder()
                .setCombined(true)
                .setNumBrokerNodes(1)
                .setNumControllerNodes(1)
                .build())
            .build();
        cluster.format();
        cluster.startup();
        cluster.waitForReadyBrokers();
        admin = cluster.admin();
        producer = new KafkaProducer<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, cluster.bootstrapServers(),
            ProducerConfig.LINGER_MS_CONFIG, 0), new StringSerializer(), new StringSerializer());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                producer.close();
                admin.close();
                cluster.close();
            } catch (Exception e) {
                // The JVM is going anyway.
            }
        }));
    }

    /** A new topic with this many partitions. */
    static String topic(String prefix, int partitions) throws Exception {
        String topic = prefix + "-" + UUID.randomUUID();
        admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
        awaitPartitions(topic, partitions);
        return topic;
    }

    static void grow(String topic, int partitions) throws Exception {
        admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(partitions))).all().get();
        awaitPartitions(topic, partitions);
    }

    /**
     * Waits until the broker serves the topic with this many partitions, each with a leader. Creating a topic or
     * partitions returns once the controller has them, and the broker learns of them a moment later: a consumer asking
     * before then finds no partitions.
     */
    private static void awaitPartitions(String topic, int partitions) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (true) {
            try {
                TopicDescription description = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
                if (description.partitions().size() == partitions
                        && description.partitions().stream().allMatch(partition -> partition.leader() != null)) {
                    return;
                }
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof UnknownTopicOrPartitionException)) {
                    throw e;
                }
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("The broker doesn't serve " + partitions + " partitions of " + topic);
            }
            Thread.sleep(10);
        }
    }

    /** Sends records whose values are these, to a partition, and waits until they are written. */
    static void send(String topic, int partition, List<String> values) throws Exception {
        for (String value : values) {
            producer.send(new ProducerRecord<>(topic, partition, value, value)).get();
        }
    }

    static KafkaSource.Builder<String, String> source(String topic) {
        return KafkaSource.builder(topic, Map.of("bootstrap.servers", cluster.bootstrapServers()), new StringDeserializer(), new StringDeserializer());
    }
}
