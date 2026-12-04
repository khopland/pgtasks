package io.github.khopland.pgtasks.rollup;

import java.util.Objects;

/**
 * Aggregated task outcome counts for a topic over a day or period.
 *
 * @param succeeded      tasks decided {@code success}
 * @param filtered       tasks decided {@code filtered}
 * @param deadLetters    tasks that failed and became dead letters
 * @param failedAttempts failed attempts that did not dead-letter (retrying or unavailable)
 * @param delayed        tasks decided {@code later}
 * @param suspended      tasks decided {@code suspended}
 */
public record Counts(long succeeded, long filtered, long deadLetters, long failedAttempts, long delayed, long suspended) {

    /** Zero across every outcome. */
    public static final Counts ZERO = new Counts(0, 0, 0, 0, 0, 0);

    public Counts {
        if (succeeded < 0 || filtered < 0 || deadLetters < 0 || failedAttempts < 0 || delayed < 0 || suspended < 0) {
            throw new IllegalArgumentException("Counts cannot be negative: " + succeeded + "," + filtered + "," + deadLetters
                + "," + failedAttempts + "," + delayed + "," + suspended);
        }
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
}
