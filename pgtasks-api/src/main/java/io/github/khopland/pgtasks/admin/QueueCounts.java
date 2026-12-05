package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Unfinished tasks of one topic. {@code due} counts delayed and retrying tasks whose time has
 * come; {@code nextRunAt} is the earliest time one of them is due, if any. {@code oldestReadyAt}
 * is when the oldest ready task (the lowest id) was pushed, if any are ready: how long the
 * topic's work has been waiting. A delayed task's delay counts in it. {@code failing} counts
 * unfinished tasks whose last run failed, dead letters included, and {@code oldestFailingAt}
 * is when the longest-failing of them first failed: the number to alert on.
 */
public final class QueueCounts {

    /** All counts zero and no timestamps. */
    public static final QueueCounts EMPTY = builder().build();

    private final long scheduled;
    private final long retrying;
    private final long ready;
    private final long active;
    private final long suspended;
    private final long deadLetters;
    private final long due;
    private final @Nullable Instant nextRunAt;
    private final @Nullable Instant oldestReadyAt;
    private final long failing;
    private final @Nullable Instant oldestFailingAt;

    private QueueCounts(Builder builder) {
        this.scheduled = builder.scheduled;
        this.retrying = builder.retrying;
        this.ready = builder.ready;
        this.active = builder.active;
        this.suspended = builder.suspended;
        this.deadLetters = builder.deadLetters;
        this.due = builder.due;
        this.nextRunAt = builder.nextRunAt;
        this.oldestReadyAt = builder.oldestReadyAt;
        this.failing = builder.failing;
        this.oldestFailingAt = builder.oldestFailingAt;
    }

    /** Starts building a {@link QueueCounts}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Delayed tasks waiting for their run time. */
    public long scheduled() {
        return scheduled;
    }

    /** Failed tasks backing off before their next attempt. */
    public long retrying() {
        return retrying;
    }

    /** Ready tasks available to claim. */
    public long ready() {
        return ready;
    }

    /** Tasks currently claimed by a node. */
    public long active() {
        return active;
    }

    /** Suspended tasks waiting to be released. */
    public long suspended() {
        return suspended;
    }

    /** Dead-lettered tasks waiting for an operator. */
    public long deadLetters() {
        return deadLetters;
    }

    /** Delayed and retrying tasks whose run time has already passed. */
    public long due() {
        return due;
    }

    /** Earliest run time among delayed and retrying tasks, or null. */
    public @Nullable Instant nextRunAt() {
        return nextRunAt;
    }

    /** When the oldest ready task was pushed, or null if none are ready. */
    public @Nullable Instant oldestReadyAt() {
        return oldestReadyAt;
    }

    /** Unfinished tasks whose last run failed (dead letters included). */
    public long failing() {
        return failing;
    }

    /** When the longest-failing unfinished task first failed, or null if none are failing. */
    public @Nullable Instant oldestFailingAt() {
        return oldestFailingAt;
    }

    /** Every unfinished task: the states together, without {@code due}, which they include. */
    public long total() {
        return scheduled + retrying + ready + active + suspended + deadLetters;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof QueueCounts that
            && scheduled == that.scheduled
            && retrying == that.retrying
            && ready == that.ready
            && active == that.active
            && suspended == that.suspended
            && deadLetters == that.deadLetters
            && due == that.due
            && Objects.equals(nextRunAt, that.nextRunAt)
            && Objects.equals(oldestReadyAt, that.oldestReadyAt)
            && failing == that.failing
            && Objects.equals(oldestFailingAt, that.oldestFailingAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(scheduled, retrying, ready, active, suspended, deadLetters, due, nextRunAt, oldestReadyAt, failing, oldestFailingAt);
    }

    @Override
    public String toString() {
        return "QueueCounts[scheduled=" + scheduled + ", retrying=" + retrying + ", ready=" + ready + ", active=" + active
            + ", suspended=" + suspended + ", deadLetters=" + deadLetters + ", due=" + due + ", nextRunAt=" + nextRunAt
            + ", oldestReadyAt=" + oldestReadyAt + ", failing=" + failing + ", oldestFailingAt=" + oldestFailingAt + "]";
    }

    /** Builds a {@link QueueCounts}. */
    public static final class Builder {

        private long scheduled;
        private long retrying;
        private long ready;
        private long active;
        private long suspended;
        private long deadLetters;
        private long due;
        private @Nullable Instant nextRunAt;
        private @Nullable Instant oldestReadyAt;
        private long failing;
        private @Nullable Instant oldestFailingAt;

        private Builder() {
        }

        /** Sets the scheduled task count. */
        public Builder scheduled(long scheduled) {
            this.scheduled = scheduled;
            return this;
        }

        /** Sets the retrying task count. */
        public Builder retrying(long retrying) {
            this.retrying = retrying;
            return this;
        }

        /** Sets the ready task count. */
        public Builder ready(long ready) {
            this.ready = ready;
            return this;
        }

        /** Sets the active task count. */
        public Builder active(long active) {
            this.active = active;
            return this;
        }

        /** Sets the suspended task count. */
        public Builder suspended(long suspended) {
            this.suspended = suspended;
            return this;
        }

        /** Sets the dead-letter task count. */
        public Builder deadLetters(long deadLetters) {
            this.deadLetters = deadLetters;
            return this;
        }

        /** Sets the count of delayed/retrying tasks already due. */
        public Builder due(long due) {
            this.due = due;
            return this;
        }

        /** Sets the earliest scheduled/retrying run time. */
        public Builder nextRunAt(@Nullable Instant nextRunAt) {
            this.nextRunAt = nextRunAt;
            return this;
        }

        /** Sets the creation time of the oldest ready task. */
        public Builder oldestReadyAt(@Nullable Instant oldestReadyAt) {
            this.oldestReadyAt = oldestReadyAt;
            return this;
        }

        /** Sets the count of failing unfinished tasks. */
        public Builder failing(long failing) {
            this.failing = failing;
            return this;
        }

        /** Sets the first-failed timestamp of the longest-failing unfinished task. */
        public Builder oldestFailingAt(@Nullable Instant oldestFailingAt) {
            this.oldestFailingAt = oldestFailingAt;
            return this;
        }

        /** Builds the immutable {@link QueueCounts}. */
        public QueueCounts build() {
            return new QueueCounts(this);
        }
    }
}
