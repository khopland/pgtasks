package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * One topic as an operator sees it: registered in the store, processed on this
 * node or not, which module registered it here, and its last snapshotted counts.
 */
public final class TopicStatus {

    private final String name;
    private final boolean processing;
    private final @Nullable String module;
    private final @Nullable Instant pausedAt;
    private final @Nullable QueueCounts counts;
    private final @Nullable Instant countedAt;

    private TopicStatus(String name, boolean processing, @Nullable String module, @Nullable Instant pausedAt,
                        @Nullable QueueCounts counts, @Nullable Instant countedAt) {
        this.name = Objects.requireNonNull(name, "name");
        this.processing = processing;
        this.module = module;
        this.pausedAt = pausedAt;
        this.counts = counts;
        this.countedAt = countedAt;
    }

    /** A topic status with its name and whether this node processes it now. */
    public static TopicStatus of(String name, boolean processing) {
        return new TopicStatus(name, processing, null, null, null, null);
    }

    /** The topic's name. */
    public String name() {
        return name;
    }

    /** Whether this node processes it now. */
    public boolean processing() {
        return processing;
    }

    /** The configurer that registered the topic on this node, or null. */
    public @Nullable String module() {
        return module;
    }

    /** When an operator paused it, so no node claims from it, or null while it runs. */
    public @Nullable Instant pausedAt() {
        return pausedAt;
    }

    /** From the last snapshot, or null if none was taken yet. */
    public @Nullable QueueCounts counts() {
        return counts;
    }

    /** When that snapshot was taken, or null. */
    public @Nullable Instant countedAt() {
        return countedAt;
    }

    /** Whether it is paused: it takes pushes, and no node claims from it until it is resumed. */
    public boolean paused() {
        return pausedAt != null;
    }

    /** Returns a copy with the configurer module name. */
    public TopicStatus withModule(@Nullable String module) {
        return new TopicStatus(name, processing, module, pausedAt, counts, countedAt);
    }

    /** Returns a copy with when the topic was paused. */
    public TopicStatus withPausedAt(@Nullable Instant pausedAt) {
        return new TopicStatus(name, processing, module, pausedAt, counts, countedAt);
    }

    /** Returns a copy with the last snapshotted counts and when they were taken. */
    public TopicStatus withCounts(@Nullable QueueCounts counts, @Nullable Instant countedAt) {
        return new TopicStatus(name, processing, module, pausedAt, counts, countedAt);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TopicStatus that
            && name.equals(that.name)
            && processing == that.processing
            && Objects.equals(module, that.module)
            && Objects.equals(pausedAt, that.pausedAt)
            && Objects.equals(counts, that.counts)
            && Objects.equals(countedAt, that.countedAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, processing, module, pausedAt, counts, countedAt);
    }

    @Override
    public String toString() {
        return "TopicStatus[name=" + name + ", processing=" + processing + ", module=" + module + ", pausedAt=" + pausedAt
            + ", counts=" + counts + ", countedAt=" + countedAt + "]";
    }
}
