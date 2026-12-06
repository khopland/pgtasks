package io.github.khopland.pgtasks.feed.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.test.CursorSourceTck;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A Kafka topic, on a broker in this JVM, passes the TCK. */
class KafkaSourceTest extends CursorSourceTck<ConsumerRecord<String, String>, Long> {

    private final AtomicInteger next = new AtomicInteger();

    @BeforeAll
    static void startBroker() throws Exception {
        Broker.start();
    }

    @Override
    protected CursorSource<ConsumerRecord<String, String>, Long> newSource() throws Exception {
        return Broker.source(Broker.topic("tck", 2)).build();
    }

    @Override
    protected List<String> append(CursorSource<ConsumerRecord<String, String>, Long> source, String partition, int count) throws Exception {
        List<String> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add("record-" + next.getAndIncrement());
        }
        Broker.send(((KafkaSource<String, String>) source).topic(), Integer.parseInt(partition), values);
        return values;
    }

    @Override
    protected String id(ConsumerRecord<String, String> entry) {
        return entry.value();
    }

    @Override
    protected Duration patience() {
        return Duration.ofSeconds(3);
    }

    @Test
    void partitions_are_the_topics_by_number_and_others_are_refused() throws Exception {
        KafkaSource<String, String> source = (KafkaSource<String, String>) source();
        assertThat(source.partitions()).containsExactly("0", "1");
        assertThatThrownBy(() -> source.read("orders", 0L, 10)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void a_source_reads_only_while_open_and_closes_when_every_engine_has_closed_it() throws Exception {
        KafkaSource<String, String> source = Broker.source(Broker.topic("open", 1)).build();
        assertThatThrownBy(source::partitions).isInstanceOf(IllegalStateException.class).hasMessageContaining("isn't open");
        source.open();
        source.open();
        source.close();
        assertThat(source.partitions()).containsExactly("0");
        source.close();
        assertThatThrownBy(source::partitions).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void settings_are_checked() {
        assertThatThrownBy(() -> Broker.source(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Broker.source("t").pollTimeout(Duration.ofSeconds(-1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Broker.source("t").requestTimeout(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
    }
}
