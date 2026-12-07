package io.github.khopland.pgtasks.feed.source;

import java.util.List;

/**
 * What every kind of feed source has: its partitions, and what it holds open on a node.
 *
 * <p>Each partition is read by one node at a time, so partitions are what spreads a feed over the
 * cluster: a Kafka topic's partitions, a sharded change log's shards, or the single partition
 * {@value #SINGLE} of a feed that can't be split, such as an Atom feed.
 */
public interface FeedSource {

    /** The partition of a feed that has only one. */
    String SINGLE = "0";

    /**
     * The partitions to read, asked when a node starts and again on each keeper run, so a source can
     * add partitions while it runs (it can't take any away: a partition once read keeps its cursor).
     * Each is a non-blank name of at most {@value io.github.khopland.pgtasks.feed.Feed#MAX_PARTITION_LENGTH}
     * characters, not starting with {@code ~}. One, {@value #SINGLE}, unless overridden.
     */
    default List<String> partitions() throws Exception {
        return List.of(SINGLE);
    }

    /**
     * What it reads, in a few words for operators, such as {@code Kafka topic orders} or a feed's
     * URL: shown with the feed in the endpoint and on the dashboard. Leave out secrets, such as
     * credentials in a URL. Its class's simple name unless overridden.
     */
    default String description() {
        return getClass().getSimpleName();
    }

    /**
     * Opens what the source keeps on a node, such as a client or a connection pool: once per engine
     * it is installed in, each time the engine starts, before anything is read.
     */
    default void open() throws Exception {
    }

    /** Closes what {@link #open} opened, once the engine has stopped reading. */
    default void close() throws Exception {
    }
}
