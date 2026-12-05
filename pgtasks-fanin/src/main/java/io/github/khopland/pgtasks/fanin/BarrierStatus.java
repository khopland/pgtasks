package io.github.khopland.pgtasks.fanin;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Current state of an open fan-in barrier waiting for child tasks to complete.
 */
public final class BarrierStatus {

    private final String rule;
    private final String barrierKey;
    private final String childTopic;
    private final String joinTopic;
    private final int expected;
    private final int completed;
    private final Instant createdAt;

    BarrierStatus(String rule, String barrierKey, String childTopic, String joinTopic,
                  int expected, int completed, Instant createdAt) {
        this.rule = Objects.requireNonNull(rule, "rule");
        this.barrierKey = Objects.requireNonNull(barrierKey, "barrierKey");
        this.childTopic = Objects.requireNonNull(childTopic, "childTopic");
        this.joinTopic = Objects.requireNonNull(joinTopic, "joinTopic");
        this.expected = expected;
        this.completed = completed;
        this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
    }

    /** The fan-in rule name. */
    public String rule() {
        return rule;
    }

    /** The barrier key grouping child tasks. */
    public String barrierKey() {
        return barrierKey;
    }

    /** The child topic whose completions advance this barrier. */
    public String childTopic() {
        return childTopic;
    }

    /** The join topic pushed when the barrier completes. */
    public String joinTopic() {
        return joinTopic;
    }

    /** Total child tasks expected before firing the join task. */
    public int expected() {
        return expected;
    }

    /** Child tasks completed so far. */
    public int completed() {
        return completed;
    }

    /** When the barrier was opened, by the store's clock. */
    public Instant createdAt() {
        return createdAt;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof BarrierStatus that
            && rule.equals(that.rule)
            && barrierKey.equals(that.barrierKey)
            && childTopic.equals(that.childTopic)
            && joinTopic.equals(that.joinTopic)
            && expected == that.expected
            && completed == that.completed
            && createdAt.equals(that.createdAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(rule, barrierKey, childTopic, joinTopic, expected, completed, createdAt);
    }

    @Override
    public String toString() {
        return "BarrierStatus[rule=" + rule + ", barrierKey=" + barrierKey + ", childTopic=" + childTopic
            + ", joinTopic=" + joinTopic + ", progress=" + completed + "/" + expected + ", createdAt=" + createdAt + "]";
    }
}
