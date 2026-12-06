package io.github.khopland.pgtasks.feed;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Something done to a feed by an operator, or a replay that finished, as its history keeps it for 30 days. */
public final class FeedAction {

    private final Instant at;
    private final String action;
    private final String partition;
    private final String detail;

    FeedAction(Instant at, String action, String partition, String detail) {
        this.at = Objects.requireNonNull(at, "at");
        this.action = Objects.requireNonNull(action, "action");
        this.partition = Objects.requireNonNull(partition, "partition");
        this.detail = Objects.requireNonNull(detail, "detail");
    }

    /** When it was done. */
    public Instant at() {
        return at;
    }

    /** What was done: {@code pause}, {@code resume}, {@code pause feed}, {@code resume feed}, {@code seek}, {@code seek feed}, {@code replay}, {@code replay cancelled} or {@code replay finished}. */
    public String action() {
        return action;
    }

    /** The partition it was done to, or empty for the whole feed. */
    public String partition() {
        return partition;
    }

    /** What else there is to say, such as the cursors a seek moved between. */
    public String detail() {
        return detail;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof FeedAction that && at.equals(that.at) && action.equals(that.action) && partition.equals(that.partition)
            && detail.equals(that.detail);
    }

    @Override
    public int hashCode() {
        return Objects.hash(at, action, partition, detail);
    }

    @Override
    public String toString() {
        return "FeedAction[" + at + " " + action + (partition.isEmpty() ? "" : " " + partition) + (detail.isEmpty() ? "" : ": " + detail) + "]";
    }
}
