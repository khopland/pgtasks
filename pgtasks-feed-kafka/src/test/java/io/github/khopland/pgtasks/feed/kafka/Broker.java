package io.github.khopland.pgtasks.feed.kafka;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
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
        return topic;
    }

    static void grow(String topic, int partitions) throws Exception {
        admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(partitions))).all().get();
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
