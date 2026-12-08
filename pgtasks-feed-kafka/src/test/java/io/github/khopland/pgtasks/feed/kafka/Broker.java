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
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * A Kafka broker in this JVM, in KRaft mode, for the tests: one node, started once by the first
 * test class that extends with it, and closed when the test run ends.
 *
 * <p>Closed by JUnit, not in a shutdown hook: the test kit deletes its log directories in a
 * shutdown hook of its own, and the JVM runs hooks at the same time. A broker still running as its
 * directory went away failed its log directory, and Kafka then halted the JVM, so surefire
 * reported the fork as crashed although every test had passed.
 */
final class Broker implements BeforeAllCallback {

    private static KafkaClusterTestKit cluster;
    private static Admin admin;
    private static KafkaProducer<String, String> producer;

    Broker() {
    }

    @Override
    public void beforeAll(ExtensionContext context) throws Exception {
        synchronized (Broker.class) {
            if (cluster != null) {
                return;
            }
            start();
            // The root store closes what it holds once every test has run, before the JVM exits.
            context.getRoot().getStore(ExtensionContext.Namespace.create(Broker.class)).put("broker", (AutoCloseable) Broker::stop);
        }
    }

    private static void start() throws Exception {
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
    }

    private static synchronized void stop() throws Exception {
        try (KafkaClusterTestKit closing = cluster; Admin closingAdmin = admin; KafkaProducer<String, String> closingProducer = producer) {
            cluster = null;
            admin = null;
            producer = null;
        }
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
