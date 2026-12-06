package io.github.khopland.pgtasks.feed;

import java.time.Instant;
import java.util.Objects;

import io.github.khopland.pgtasks.admin.QueueState;

import org.jspecify.annotations.Nullable;

/**
 * A replay as an operator sees it: the part of a partition it reads again, and how far it has got.
 * A replay that reached its end is gone.
 */
public final class ReplayStatus {

    private final String id;
    private final String feed;
    private final String partition;
    private final String from;
    private final String to;
    private final String cursor;
    private final Instant startedAt;
    private final @Nullable QueueState poll;

    ReplayStatus(String id, String feed, String partition, String from, String to, String cursor, Instant startedAt, @Nullable QueueState poll) {
        this.id = Objects.requireNonNull(id, "id");
        this.feed = Objects.requireNonNull(feed, "feed");
        this.partition = Objects.requireNonNull(partition, "partition");
        this.from = Objects.requireNonNull(from, "from");
        this.to = Objects.requireNonNull(to, "to");
        this.cursor = Objects.requireNonNull(cursor, "cursor");
        this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
        this.poll = poll;
    }

    /** What the replay is known by, and what its tasks carry in the {@value Feeds#REPLAY_HEADER} header. */
    public String id() {
        return id;
    }

    /** The feed's name. */
    public String feed() {
        return feed;
    }

    /** The partition it reads again. */
    public String partition() {
        return partition;
    }

    /** Where it started. */
    public String from() {
        return from;
    }

    /** Where it stops: it reads no entry that ends after this cursor. */
    public String to() {
        return to;
    }

    /** Where it reads from next. */
    public String cursor() {
        return cursor;
    }

    /** When it was started. */
    public Instant startedAt() {
        return startedAt;
    }

    /** What its poll task is doing, or null if it has none (until the keeper seeds one). */
    public @Nullable QueueState poll() {
        return poll;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof ReplayStatus that && id.equals(that.id) && feed.equals(that.feed) && partition.equals(that.partition)
            && from.equals(that.from) && to.equals(that.to) && cursor.equals(that.cursor) && startedAt.equals(that.startedAt) && poll == that.poll;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, feed, partition, from, to, cursor, startedAt, poll);
    }

    @Override
    public String toString() {
        return "ReplayStatus[" + id + " of " + feed + "/" + partition + " from " + from + " to " + to + ", at " + cursor + "]";
    }
}
