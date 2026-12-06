package io.github.khopland.pgtasks.feed.source;

import java.time.Instant;

/**
 * A {@link CursorSource} that can find a point in time: Kafka's offsets for a timestamp, Kinesis's
 * {@code AT_TIMESTAMP}, an Atom feed's {@code updated}. Operators can then seek to a time, or
 * replay the entries between two times.
 *
 * @param <C> the cursor
 */
public interface TimeSeekable<C> {

    /** The cursor before the partition's first entry at or after {@code time}, or after its last if there is none. */
    C at(String partition, Instant time) throws Exception;
}
