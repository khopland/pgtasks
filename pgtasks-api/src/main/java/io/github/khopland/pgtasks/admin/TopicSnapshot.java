package io.github.khopland.pgtasks.admin;

import java.time.Instant;

/**
 * A topic's queue counts as the housekeeping leader last took them, which the metrics read.
 *
 * @param topic   the topic's name
 * @param counts  its unfinished tasks per state
 * @param takenAt when the counts were taken, by the store's clock
 */
public record TopicSnapshot(String topic, QueueCounts counts, Instant takenAt) {
}
