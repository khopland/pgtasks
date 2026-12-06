/** A Kafka topic as a pgtasks feed. */
module io.github.khopland.pgtasks.feed.kafka {
    requires transitive io.github.khopland.pgtasks.feed;
    requires transitive kafka.clients;
    requires org.jspecify;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.feed.kafka;
}
