package io.github.khopland.pgtasks.rollup;

import java.util.Objects;

/**
 * Side-by-side outcome counts for one topic across two periods or years. Delta helpers return
 * {@code second - first}: positive when the second period is higher.
 *
 * @param topic  the topic name
 * @param first  totals for the first (baseline) period
 * @param second totals for the second (compared) period
 */
public record PeriodComparison(String topic, Counts first, Counts second) {

    public PeriodComparison {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(first, "first");
        Objects.requireNonNull(second, "second");
    }

    /** Change in succeeded tasks ({@code second.succeeded() - first.succeeded()}). */
    public long succeededDelta() {
        return second.succeeded() - first.succeeded();
    }

    /** Change in filtered tasks ({@code second.filtered() - first.filtered()}). */
    public long filteredDelta() {
        return second.filtered() - first.filtered();
    }

    /** Change in dead-lettered tasks ({@code second.deadLetters() - first.deadLetters()}). */
    public long deadLettersDelta() {
        return second.deadLetters() - first.deadLetters();
    }

    /** Change in failed attempts ({@code second.failedAttempts() - first.failedAttempts()}). */
    public long failedAttemptsDelta() {
        return second.failedAttempts() - first.failedAttempts();
    }

    /** Change in delayed tasks ({@code second.delayed() - first.delayed()}). */
    public long delayedDelta() {
        return second.delayed() - first.delayed();
    }

    /** Change in suspended tasks ({@code second.suspended() - first.suspended()}). */
    public long suspendedDelta() {
        return second.suspended() - first.suspended();
    }

    /** Change in terminal outcomes ({@code second.finished() - first.finished()}). */
    public long finishedDelta() {
        return second.finished() - first.finished();
    }
}
