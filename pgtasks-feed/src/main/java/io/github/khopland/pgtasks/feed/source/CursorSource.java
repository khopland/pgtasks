package io.github.khopland.pgtasks.feed.source;

/**
 * A feed whose position pgtasks keeps: reads a page of entries after a cursor, and says where the
 * next page starts. The cursor moves only in the transaction that pushes the tasks made from the
 * page, so a page whose commit fails is read again from the same cursor.
 *
 * <p>A read must be repeatable: reading again from a cursor gives the same entries in the same
 * order, as far as the feed still has them, or the page whose commit failed is lost. And it must
 * not have effects of its own, since it can be repeated. A node reads each partition alone, but
 * a node that hangs can still be reading while another takes the partition over; only one of
 * their pages is ever committed.
 *
 * @param <E> what an entry of the feed is
 * @param <C> what a cursor is: an offset, an id, a link, or whatever the feed resumes from
 */
public interface CursorSource<E, C> extends FeedSource {

    /** How cursors are stored. */
    CursorCodec<C> cursors();

    /** Where a partition is read from before anything is stored for it, and after a reset to its beginning. */
    C beginning(String partition) throws Exception;

    /**
     * The entries after {@code cursor}, oldest first, at most {@code max} of them, and the cursor
     * after the last one. Empty, with the same cursor, when there is nothing new. Throws when the
     * feed can't be read: the read is retried with backoff, and never given up.
     */
    Page<E, C> read(String partition, C cursor, int max) throws Exception;
}
