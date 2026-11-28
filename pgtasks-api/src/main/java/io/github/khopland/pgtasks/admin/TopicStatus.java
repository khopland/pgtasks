package io.github.khopland.pgtasks.admin;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * One topic as an operator sees it: registered in the store, processed on this
 * node or not, which module registered it here, and its last snapshotted counts.
 *
 * @param processing  whether this node processes it now
 * @param module      the configurer that registered the topic on this node, or null
 * @param pausedAt    when an operator paused it, so no node claims from it, or null while it runs
 * @param counts      from the last snapshot, or null if none was taken yet
 * @param countedAt   when that snapshot was taken, or null
 */
public record TopicStatus(String name, boolean processing, @Nullable String module, @Nullable Instant pausedAt, @Nullable QueueCounts counts,
                          @Nullable Instant countedAt) {

    /** Whether it is paused: it takes pushes, and no node claims from it until it is resumed. */
    public boolean paused() {
        return pausedAt != null;
    }
}
