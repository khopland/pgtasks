package io.github.khopland.pgtasks.rollup;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Aggregated task outcome counts for a topic over a day or period.
 */
public final class Counts {

    /** Zero across every outcome. */
    public static final Counts ZERO = new Counts(0, 0, 0, 0, 0, 0);

    private final long succeeded;
    private final long filtered;
    private final long deadLetters;
    private final long failedAttempts;
    private final long delayed;
    private final long suspended;

    private Counts(long succeeded, long filtered, long deadLetters, long failedAttempts, long delayed, long suspended) {
        if (succeeded < 0 || filtered < 0 || deadLetters < 0 || failedAttempts < 0 || delayed < 0 || suspended < 0) {
            throw new IllegalArgumentException("Counts cannot be negative: " + succeeded + "," + filtered + "," + deadLetters
                + "," + failedAttempts + "," + delayed + "," + suspended);
        }
        this.succeeded = succeeded;
        this.filtered = filtered;
        this.deadLetters = deadLetters;
        this.failedAttempts = failedAttempts;
        this.delayed = delayed;
        this.suspended = suspended;
    }

    /** Creates outcome counts from individual counters. */
    public static Counts of(long succeeded, long filtered, long deadLetters, long failedAttempts, long delayed, long suspended) {
        if (succeeded == 0 && filtered == 0 && deadLetters == 0 && failedAttempts == 0 && delayed == 0 && suspended == 0) {
            return ZERO;
        }
        return new Counts(succeeded, filtered, deadLetters, failedAttempts, delayed, suspended);
    }

    /** Tasks decided {@code success}. */
    public long succeeded() {
        return succeeded;
    }

    /** Tasks decided {@code filtered}. */
    public long filtered() {
        return filtered;
    }

    /** Tasks that failed and became dead letters. */
    public long deadLetters() {
        return deadLetters;
    }

    /** Failed attempts that did not dead-letter (retrying or unavailable). */
    public long failedAttempts() {
        return failedAttempts;
    }

    /** Tasks decided {@code later}. */
    public long delayed() {
        return delayed;
    }

    /** Tasks decided {@code suspended}. */
    public long suspended() {
        return suspended;
    }

    /** The element-wise sum of these counts and {@code other}. */
    public Counts plus(Counts other) {
        Objects.requireNonNull(other, "other");
        if (other.isEmpty()) {
            return this;
        }
        if (isEmpty()) {
            return other;
        }
        return new Counts(
            succeeded + other.succeeded,
            filtered + other.filtered,
            deadLetters + other.deadLetters,
            failedAttempts + other.failedAttempts,
            delayed + other.delayed,
            suspended + other.suspended);
    }

    /** Tasks that reached a terminal completion outcome: succeeded, filtered, or dead-lettered. */
    public long finished() {
        return succeeded + filtered + deadLetters;
    }

    /** Every recorded task result across all outcomes. */
    public long total() {
        return succeeded + filtered + deadLetters + failedAttempts + delayed + suspended;
    }

    /** Whether every count is zero. */
    public boolean isEmpty() {
        return succeeded == 0 && filtered == 0 && deadLetters == 0 && failedAttempts == 0 && delayed == 0 && suspended == 0;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Counts that
            && succeeded == that.succeeded
            && filtered == that.filtered
            && deadLetters == that.deadLetters
            && failedAttempts == that.failedAttempts
            && delayed == that.delayed
            && suspended == that.suspended;
    }

    @Override
    public int hashCode() {
        return Objects.hash(succeeded, filtered, deadLetters, failedAttempts, delayed, suspended);
    }

    @Override
    public String toString() {
        return "Counts[succeeded=" + succeeded + ", filtered=" + filtered + ", deadLetters=" + deadLetters
            + ", failedAttempts=" + failedAttempts + ", delayed=" + delayed + ", suspended=" + suspended + "]";
    }
}
