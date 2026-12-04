package io.github.khopland.pgtasks.rollup;

import java.time.LocalDate;
import java.util.Objects;

/**
 * One topic's outcome counts for a single calendar day in the rollup's configured time zone.
 *
 * @param day    the calendar day of the rollup bucket
 * @param topic  the topic name
 * @param counts the aggregated outcome counts for that day and topic
 */
public record DailyCounts(LocalDate day, String topic, Counts counts) {

    public DailyCounts {
        Objects.requireNonNull(day, "day");
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(counts, "counts");
    }
}
