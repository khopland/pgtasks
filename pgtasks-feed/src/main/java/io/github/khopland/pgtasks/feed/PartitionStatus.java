package io.github.khopland.pgtasks.feed;

import java.time.Instant;
import java.util.Objects;

import io.github.khopland.pgtasks.admin.QueueState;

import org.jspecify.annotations.Nullable;

/**
 * A partition of a feed as an operator sees it: where it is read from next, whether it is paused,
 * and what its poll is doing.
 */
public final class PartitionStatus {

    private final String feed;
    private final String partition;
    private final @Nullable String cursor;
    private final @Nullable Instant cursorUpdatedAt;
    private final @Nullable Instant pausedAt;
    private final boolean feedPaused;
    private final @Nullable QueueState poll;
    private final @Nullable Instant nextPollAt;

    PartitionStatus(String feed, String partition, @Nullable String cursor, @Nullable Instant cursorUpdatedAt, @Nullable Instant pausedAt,
                    boolean feedPaused, @Nullable QueueState poll, @Nullable Instant nextPollAt) {
        this.feed = Objects.requireNonNull(feed, "feed");
        this.partition = Objects.requireNonNull(partition, "partition");
        this.cursor = cursor;
        this.cursorUpdatedAt = cursorUpdatedAt;
        this.pausedAt = pausedAt;
        this.feedPaused = feedPaused;
        this.poll = poll;
        this.nextPollAt = nextPollAt;
    }

    /** The feed's name. */
    public String feed() {
        return feed;
    }

    /** The partition's name. */
    public String partition() {
        return partition;
    }

    /** Where the partition is read from next, as stored; null until a first page with entries commits or a seek. */
    public @Nullable String cursor() {
        return cursor;
    }

    /** When the cursor last moved. */
    public @Nullable Instant cursorUpdatedAt() {
        return cursorUpdatedAt;
    }

    /** Since when the partition is paused, or null if it isn't. */
    public @Nullable Instant pausedAt() {
        return pausedAt;
    }

    /** Whether the partition is paused, on its own or with the whole feed. */
    public boolean paused() {
        return pausedAt != null || feedPaused;
    }

    /** Whether the whole feed is paused (its topic is). */
    public boolean feedPaused() {
        return feedPaused;
    }

    /** What the partition's poll task is doing, or null if it has none (until the keeper seeds one). */
    public @Nullable QueueState poll() {
        return poll;
    }

    /** When the partition is read next, if its poll waits. */
    public @Nullable Instant nextPollAt() {
        return nextPollAt;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof PartitionStatus that && feed.equals(that.feed) && partition.equals(that.partition)
            && Objects.equals(cursor, that.cursor) && Objects.equals(cursorUpdatedAt, that.cursorUpdatedAt)
            && Objects.equals(pausedAt, that.pausedAt) && feedPaused == that.feedPaused && poll == that.poll
            && Objects.equals(nextPollAt, that.nextPollAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(feed, partition, cursor, cursorUpdatedAt, pausedAt, feedPaused, poll, nextPollAt);
    }

    @Override
    public String toString() {
        return "PartitionStatus[" + feed + "/" + partition + " at " + cursor + (paused() ? ", paused" : "") + ", poll " + poll + "]";
    }
}
