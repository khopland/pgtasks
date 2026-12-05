package io.github.khopland.pgtasks.fanin;

import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.pgtasks.engine.TaskObserver;

import org.jspecify.annotations.Nullable;

/**
 * Current state of an open fan-in barrier waiting for child tasks to finish.
 */
public final class BarrierStatus {

    private final String rule;
    private final String barrierKey;
    private final String childTopic;
    private final String joinTopic;
    private final FailurePolicy.Kind policy;
    private final @Nullable String failureTopic;
    private final int expected;
    private final int succeeded;
    private final int unsuccessful;
    private final Map<TaskObserver.Result, Integer> unsuccessfulResults;
    private final Instant createdAt;

    BarrierStatus(String rule, String barrierKey, String childTopic, String joinTopic, FailurePolicy.Kind policy,
                  @Nullable String failureTopic, int expected, int succeeded, int unsuccessful,
                  Map<TaskObserver.Result, Integer> unsuccessfulResults, Instant createdAt) {
        this.rule = Objects.requireNonNull(rule, "rule");
        this.barrierKey = Objects.requireNonNull(barrierKey, "barrierKey");
        this.childTopic = Objects.requireNonNull(childTopic, "childTopic");
        this.joinTopic = Objects.requireNonNull(joinTopic, "joinTopic");
        this.policy = Objects.requireNonNull(policy, "policy");
        this.failureTopic = failureTopic;
        this.expected = expected;
        this.succeeded = succeeded;
        this.unsuccessful = unsuccessful;
        this.unsuccessfulResults = unsuccessfulResults.isEmpty()
            ? Map.of() : Collections.unmodifiableMap(new EnumMap<>(unsuccessfulResults));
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

    /** The rule's failure policy. */
    public FailurePolicy.Kind policy() {
        return policy;
    }

    /** The topic a {@link FailurePolicy.Kind#FAIL_FAST} rule pushes its failure task to, or null for the others. */
    public @Nullable String failureTopic() {
        return failureTopic;
    }

    /** Total child tasks the barrier was opened for. */
    public int expected() {
        return expected;
    }

    /** Child tasks that finished as succeeded or filtered so far. */
    public int succeeded() {
        return succeeded;
    }

    /** Child tasks that finished unsuccessfully so far (discarded, cancelled, expired, ...). */
    public int unsuccessful() {
        return unsuccessful;
    }

    /** Child tasks that finished so far, succeeded or not. */
    public int finished() {
        return succeeded + unsuccessful;
    }

    /** How the unsuccessful children ended, by result; see {@link JoinSummary#unsuccessfulResults()}. */
    public Map<TaskObserver.Result, Integer> unsuccessfulResults() {
        return unsuccessfulResults;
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
            && policy == that.policy
            && Objects.equals(failureTopic, that.failureTopic)
            && expected == that.expected
            && succeeded == that.succeeded
            && unsuccessful == that.unsuccessful
            && unsuccessfulResults.equals(that.unsuccessfulResults)
            && createdAt.equals(that.createdAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(rule, barrierKey, childTopic, joinTopic, policy, failureTopic, expected, succeeded, unsuccessful,
            unsuccessfulResults, createdAt);
    }

    @Override
    public String toString() {
        return "BarrierStatus[rule=" + rule + ", barrierKey=" + barrierKey + ", childTopic=" + childTopic
            + ", joinTopic=" + joinTopic + ", policy=" + policy.label() + ", succeeded=" + succeeded + ", unsuccessful=" + unsuccessful
            + (unsuccessfulResults.isEmpty() ? "" : " " + unsuccessfulResults) + ", expected=" + expected
            + ", createdAt=" + createdAt + "]";
    }
}
