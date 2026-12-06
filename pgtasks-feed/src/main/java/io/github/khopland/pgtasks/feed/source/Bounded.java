package io.github.khopland.pgtasks.feed.source;

/**
 * A {@link CursorSource} that can say where each entry ends and put cursors in order, so a part of
 * the feed can be read again up to a cursor and no further: Kafka's offsets, a byte offset into a
 * JSON Text Sequence, a stream entry id. A source needs this to be {@linkplain
 * io.github.khopland.pgtasks.feed.Feeds#replay(String, String, String, String) replayed}.
 *
 * @param <E> an entry
 * @param <C> the cursor
 */
public interface Bounded<E, C> {

    /** The cursor just after this entry of the partition: a read from it starts with the next entry. */
    C after(String partition, E entry);

    /** Orders two cursors of the partition: negative if {@code left} comes first, 0 if they are the same place. */
    int compare(String partition, C left, C right);
}
