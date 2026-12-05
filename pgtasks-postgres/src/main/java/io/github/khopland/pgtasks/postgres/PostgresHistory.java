package io.github.khopland.pgtasks.postgres;

import java.time.Duration;
import java.util.Collection;
import java.util.Objects;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * How {@link PostgresTaskStore} stores and maintains finished task history in {@code pgtasks.task}:
 *
 * <ul>
 *   <li>{@link #unpartitioned()} (the default) — a single plain table, cleaned by batched
 *       retention deletes; needs no runtime DDL privileges;</li>
 *   <li>{@link #partitioned()} — {@code PARTITION BY RANGE (completed_at)} with automated
 *       partition pre-creation, optional archive evacuation of {@code Retention.forever()}
 *       outcomes and configured archive topics into {@code pgtasks.task_archive}, and O(1)
 *       non-blocking drops via {@code DETACH PARTITION CONCURRENTLY}.</li>
 * </ul>
 */
public final class PostgresHistory {

    /** Default duration of each time-range partition: 1 day. */
    public static final Duration DEFAULT_PARTITION_DURATION = Duration.ofDays(1);

    /** Default number of upcoming partitions kept pre-created ahead of {@code now}. */
    public static final int DEFAULT_PARTITIONS_AHEAD = 7;

    private static final PostgresHistory UNPARTITIONED = new PostgresHistory(false, DEFAULT_PARTITION_DURATION, DEFAULT_PARTITIONS_AHEAD, true, Set.of());

    private final boolean partitioned;
    private final Duration partitionDuration;
    private final int partitionsAhead;
    private final boolean evacuateToArchive;
    private final Set<String> archiveTopics;

    private PostgresHistory(boolean partitioned, Duration partitionDuration, int partitionsAhead,
                            boolean evacuateToArchive, Set<String> archiveTopics) {
        this.partitioned = partitioned;
        this.partitionDuration = Objects.requireNonNull(partitionDuration, "partitionDuration");
        if (partitionDuration.compareTo(Duration.ofMinutes(1)) < 0 || partitionDuration.compareTo(Duration.ofDays(366)) > 0) {
            throw new IllegalArgumentException("partitionDuration must be between 1 minute and 366 days, not " + partitionDuration);
        }
        if (partitionsAhead < 1) {
            throw new IllegalArgumentException("partitionsAhead must be at least 1, not " + partitionsAhead);
        }
        this.partitionsAhead = partitionsAhead;
        this.evacuateToArchive = evacuateToArchive;
        this.archiveTopics = Set.copyOf(Objects.requireNonNull(archiveTopics, "archiveTopics"));
    }

    /** Plain unpartitioned {@code pgtasks.task} table (the default). */
    public static PostgresHistory unpartitioned() {
        return UNPARTITIONED;
    }

    /** Opt-in {@code PARTITION BY RANGE (completed_at)} history with daily partitions, 7 ahead, and archive evacuation enabled. */
    public static PostgresHistory partitioned() {
        return new PostgresHistory(true, DEFAULT_PARTITION_DURATION, DEFAULT_PARTITIONS_AHEAD, true, Set.of());
    }

    /** Whether {@code pgtasks.task} uses time-range partitioning on {@code completed_at}. */
    public boolean isPartitioned() {
        return partitioned;
    }

    /** Span of each range partition (default 1 day). */
    public Duration partitionDuration() {
        return partitionDuration;
    }

    /** How many partitions ahead of the current partition to keep pre-created (default 7). */
    public int partitionsAhead() {
        return partitionsAhead;
    }

    /** Whether {@code Retention.forever()} outcomes and {@link #archiveTopics()} are evacuated to {@code task_archive} before dropping a partition. */
    public boolean evacuateToArchive() {
        return evacuateToArchive;
    }

    /** Topic names whose finished rows are always evacuated to {@code task_archive} before their partition is dropped. */
    public Set<String> archiveTopics() {
        return archiveTopics;
    }

    /** Returns a copy with the given partition duration (1 minute to 366 days). */
    public PostgresHistory withPartitionDuration(Duration partitionDuration) {
        return new PostgresHistory(partitioned, partitionDuration, partitionsAhead, evacuateToArchive, archiveTopics);
    }

    /** Returns a copy with the given number of pre-created upcoming partitions (at least 1). */
    public PostgresHistory withPartitionsAhead(int partitionsAhead) {
        return new PostgresHistory(partitioned, partitionDuration, partitionsAhead, evacuateToArchive, archiveTopics);
    }

    /** Returns a copy controlling archive evacuation before partition drop. */
    public PostgresHistory withEvacuateToArchive(boolean evacuateToArchive) {
        return new PostgresHistory(partitioned, partitionDuration, partitionsAhead, evacuateToArchive, archiveTopics);
    }

    /** Returns a copy naming topics whose rows are evacuated to {@code task_archive} before partition drop. */
    public PostgresHistory withArchiveTopics(Collection<String> archiveTopics) {
        return new PostgresHistory(partitioned, partitionDuration, partitionsAhead, evacuateToArchive, Set.copyOf(archiveTopics));
    }

    /** Returns a copy naming topics whose rows are evacuated to {@code task_archive} before partition drop. */
    public PostgresHistory withArchiveTopics(String... archiveTopics) {
        return withArchiveTopics(Set.of(archiveTopics));
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof PostgresHistory that
            && partitioned == that.partitioned
            && partitionDuration.equals(that.partitionDuration)
            && partitionsAhead == that.partitionsAhead
            && evacuateToArchive == that.evacuateToArchive
            && archiveTopics.equals(that.archiveTopics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(partitioned, partitionDuration, partitionsAhead, evacuateToArchive, archiveTopics);
    }

    @Override
    public String toString() {
        if (!partitioned) {
            return "PostgresHistory[unpartitioned]";
        }
        return "PostgresHistory[partitioned, duration=" + partitionDuration + ", ahead=" + partitionsAhead
            + ", evacuate=" + evacuateToArchive + ", archiveTopics=" + archiveTopics + "]";
    }
}
