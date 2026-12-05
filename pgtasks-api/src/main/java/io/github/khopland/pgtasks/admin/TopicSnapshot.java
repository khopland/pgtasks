package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** A topic's queue counts as the housekeeping leader last took them, which the metrics read. */
public final class TopicSnapshot {

    private final String topic;
    private final QueueCounts counts;
    private final Instant takenAt;

    /**
     * Creates a snapshot.
     *
     * @param topic   the topic's name
     * @param counts  its unfinished tasks per state
     * @param takenAt when the counts were taken, by the store's clock
     */
    public TopicSnapshot(String topic, QueueCounts counts, Instant takenAt) {
        this.topic = Objects.requireNonNull(topic, "topic");
        this.counts = Objects.requireNonNull(counts, "counts");
        this.takenAt = Objects.requireNonNull(takenAt, "takenAt");
    }

    /** The topic's name. */
    public String topic() {
        return topic;
    }

    /** Its unfinished tasks per state. */
    public QueueCounts counts() {
        return counts;
    }

    /** When the counts were taken, by the store's clock. */
    public Instant takenAt() {
        return takenAt;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TopicSnapshot that
            && topic.equals(that.topic)
            && counts.equals(that.counts)
            && takenAt.equals(that.takenAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, counts, takenAt);
    }

    @Override
    public String toString() {
        return "TopicSnapshot[topic=" + topic + ", counts=" + counts + ", takenAt=" + takenAt + "]";
    }
}
