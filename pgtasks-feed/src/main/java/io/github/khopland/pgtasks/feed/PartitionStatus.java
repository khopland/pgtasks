package io.github.khopland.pgtasks.feed;

import java.time.Instant;
import java.util.Objects;

import io.github.khopland.pgtasks.admin.QueueState;

import org.jspecify.annotations.Nullable;

/**
 * A partition of a feed as an operator sees it: where it is read from next, how far behind, whether
 * it is paused, and what its poll is doing.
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
    private final int failures;
    private final @Nullable Instant failingSince;
    private final @Nullable Long lag;

    PartitionStatus(String feed, String partition, @Nullable String cursor, @Nullable Instant cursorUpdatedAt, @Nullable Instant pausedAt,
                    boolean feedPaused, @Nullable QueueState poll, @Nullable Instant nextPollAt, int failures, @Nullable Instant failingSince,
                    @Nullable Long lag) {
        this.feed = Objects.requireNonNull(feed, "feed");
        this.partition = Objects.requireNonNull(partition, "partition");
        this.cursor = cursor;
        this.cursorUpdatedAt = cursorUpdatedAt;
        this.pausedAt = pausedAt;
        this.feedPaused = feedPaused;
        this.poll = poll;
        this.nextPollAt = nextPollAt;
        this.failures = failures;
        this.failingSince = failingSince;
        this.lag = lag;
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

    /**
     * How many reads of the partition failed in a row, 0 if the last one didn't. A feed is retried
     * forever, from a second up to five minutes apart; the error is on the poll task, in the
     * feed's topic.
     */
    public int failures() {
        return failures;
    }

    /** Since when its reads fail, or null if the last one didn't. */
    public @Nullable Instant failingSince() {
        return failingSince;
    }

    /**
     * How many entries come after the cursor, if the source is {@link io.github.khopland.pgtasks.feed.source.Lag}
     * and could say; null otherwise.
     */
    public @Nullable Long lag() {
        return lag;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof PartitionStatus that && feed.equals(that.feed) && partition.equals(that.partition)
            && Objects.equals(cursor, that.cursor) && Objects.equals(cursorUpdatedAt, that.cursorUpdatedAt)
            && Objects.equals(pausedAt, that.pausedAt) && feedPaused == that.feedPaused && poll == that.poll
            && Objects.equals(nextPollAt, that.nextPollAt) && failures == that.failures && Objects.equals(failingSince, that.failingSince)
            && Objects.equals(lag, that.lag);
    }

    @Override
    public int hashCode() {
        return Objects.hash(feed, partition, cursor, cursorUpdatedAt, pausedAt, feedPaused, poll, nextPollAt, failures, failingSince, lag);
    }

    @Override
    public String toString() {
        return "PartitionStatus[" + feed + "/" + partition + " at " + cursor + (lag == null ? "" : ", " + lag + " behind")
            + (paused() ? ", paused" : "") + ", poll " + poll + (failures > 0 ? ", " + failures + " failures in a row" : "") + "]";
    }
}
