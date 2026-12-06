package io.github.khopland.pgtasks.feed.source;

/**
 * A {@link CursorSource} that can say how far a cursor is behind the newest entry of its
 * partition: a Kafka partition's end offset less the cursor, the entries left in a stream. The
 * {@code feeds} view, {@link io.github.khopland.pgtasks.feed.PartitionStatus#lag()} and the feed
 * metrics show it, so a feed falling behind is seen before its entries are late.
 *
 * @param <C> the source's cursor
 */
public interface Lag<C> {

    /**
     * How many entries of the partition come after the cursor now. Keep it cheap, such as one
     * request for the end offset: it is asked for each partition whenever the feeds' status is read,
     * by the view and the metrics.
     */
    long behind(String partition, C cursor) throws Exception;
}
