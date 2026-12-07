/** Metrics and tracing through Micrometer. */
module io.github.khopland.pgtasks.micrometer {
    requires transitive io.github.khopland.pgtasks.engine;
    requires transitive micrometer.core;
    requires transitive micrometer.observation;
    // FeedMetrics, for applications that read feeds.
    requires static transitive io.github.khopland.pgtasks.feed;
    // FlowMetrics, for applications that run workflows.
    requires static transitive io.github.khopland.pgtasks.flow;
    requires org.slf4j;

    exports io.github.khopland.pgtasks.micrometer;
}
