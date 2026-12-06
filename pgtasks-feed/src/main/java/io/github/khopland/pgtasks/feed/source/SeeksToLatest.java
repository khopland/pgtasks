package io.github.khopland.pgtasks.feed.source;

/**
 * A {@link CursorSource} that knows where a partition ends now, so an operator can skip everything
 * there is and read only what comes after: Kafka's end offsets, an Atom feed's newest entry.
 *
 * @param <C> the source's cursor
 */
public interface SeeksToLatest<C> {

    /** The cursor after the newest entry the partition has now. */
    C latest(String partition) throws Exception;
}
