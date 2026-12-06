package io.github.khopland.pgtasks.feed.source;

import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * What one read of a {@link CursorSource} found: the entries, oldest first, the cursor after the
 * last of them, and whether there is more to read at once.
 *
 * @param <E> an entry
 * @param <C> the cursor
 */
public final class Page<E, C> {

    private final List<E> entries;
    private final C next;
    private final boolean hasMore;

    private Page(List<E> entries, C next, boolean hasMore) {
        this.entries = List.copyOf(Objects.requireNonNull(entries, "entries"));
        this.next = Objects.requireNonNull(next, "next");
        this.hasMore = hasMore;
    }

    /** Entries, the cursor after them, and whether the next page can be read at once rather than after the poll interval. */
    public static <E, C> Page<E, C> of(List<E> entries, C next, boolean hasMore) {
        return new Page<>(entries, next, hasMore);
    }

    /** The last entries there are for now: the next read waits for the poll interval. */
    public static <E, C> Page<E, C> last(List<E> entries, C next) {
        return new Page<>(entries, next, false);
    }

    /** Entries with more after them: the next page is read at once. */
    public static <E, C> Page<E, C> more(List<E> entries, C next) {
        return new Page<>(entries, next, true);
    }

    /** Nothing new after this cursor. */
    public static <E, C> Page<E, C> empty(C cursor) {
        return new Page<>(List.of(), cursor, false);
    }

    /** The entries, oldest first. */
    public List<E> entries() {
        return entries;
    }

    /** The cursor after the last entry, where the next read starts. */
    public C next() {
        return next;
    }

    /** Whether the next page can be read at once. */
    public boolean hasMore() {
        return hasMore;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Page<?, ?> that && entries.equals(that.entries) && next.equals(that.next) && hasMore == that.hasMore;
    }

    @Override
    public int hashCode() {
        return Objects.hash(entries, next, hasMore);
    }

    @Override
    public String toString() {
        return "Page[" + entries.size() + " entries, next=" + next + (hasMore ? ", more" : "") + "]";
    }
}
