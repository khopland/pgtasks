package io.github.khopland.pgtasks.fanin;

import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.pgtasks.engine.TaskObserver;

import org.jspecify.annotations.Nullable;

/**
 * How a fan-in barrier's children ended when it closed, given to the function that builds the join
 * (or {@linkplain FailurePolicy#failFast failure}) task's payload. Built inside the completion
 * transaction that closes the barrier.
 *
 * <p>See {@link FailurePolicy} for which results count as succeeded and which as unsuccessful.
 */
public final class JoinSummary {

    /** Why the barrier closed. */
    public enum Reason {
        /** Enough children finished for its policy: the join task is pushed. */
        COMPLETED,
        /** A child finished unsuccessfully under {@link FailurePolicy.Kind#FAIL_FAST}: the failure task is pushed. */
        FAILED_FAST,
        /** An operator triggered the join early ({@link FanIn#triggerNow}), whatever its children had done. */
        TRIGGERED
    }

    /**
     * A child task of the barrier.
     *
     * @param taskId     the task's id
     * @param identifier the task's identifier
     * @param result     how it ended
     */
    public record Child(long taskId, String identifier, TaskObserver.Result result) {

        /** Checks the parts. */
        public Child {
            Objects.requireNonNull(identifier, "identifier");
            Objects.requireNonNull(result, "result");
        }
    }

    private final String rule;
    private final String barrierKey;
    private final Reason reason;
    private final int expected;
    private final int succeeded;
    private final int unsuccessful;
    private final Map<TaskObserver.Result, Integer> unsuccessfulResults;
    private final @Nullable Child firstUnsuccessful;

    JoinSummary(String rule, String barrierKey, Reason reason, int expected, int succeeded, int unsuccessful,
                Map<TaskObserver.Result, Integer> unsuccessfulResults, @Nullable Child firstUnsuccessful) {
        this.rule = Objects.requireNonNull(rule, "rule");
        this.barrierKey = Objects.requireNonNull(barrierKey, "barrierKey");
        this.reason = Objects.requireNonNull(reason, "reason");
        this.expected = expected;
        this.succeeded = succeeded;
        this.unsuccessful = unsuccessful;
        this.unsuccessfulResults = unsuccessfulResults.isEmpty()
            ? Map.of() : Collections.unmodifiableMap(new EnumMap<>(unsuccessfulResults));
        this.firstUnsuccessful = firstUnsuccessful;
    }

    /** The fan-in rule's name. */
    public String rule() {
        return rule;
    }

    /** The barrier key, also the identifier of the task this summary's payload goes into. */
    public String barrierKey() {
        return barrierKey;
    }

    /** Why the barrier closed. */
    public Reason reason() {
        return reason;
    }

    /** How many children the barrier was opened for. */
    public int expected() {
        return expected;
    }

    /** Children that finished as succeeded or filtered. */
    public int succeeded() {
        return succeeded;
    }

    /** Children that finished any other way: discarded, cancelled, expired, and the like. */
    public int unsuccessful() {
        return unsuccessful;
    }

    /** Children that finished, succeeded or not. */
    public int finished() {
        return succeeded + unsuccessful;
    }

    /** Whether every expected child succeeded: none finished unsuccessfully and none is missing. */
    public boolean allSucceeded() {
        return unsuccessful == 0 && succeeded >= expected;
    }

    /**
     * How the unsuccessful children ended, by result, such as {@code {DISCARDED=1, CANCELLED=2}};
     * empty if none did. A result this version doesn't know (written by a newer node) counts in
     * {@link #unsuccessful()} but isn't listed here.
     */
    public Map<TaskObserver.Result, Integer> unsuccessfulResults() {
        return unsuccessfulResults;
    }

    /**
     * The first child that finished unsuccessfully, or null if none did; under
     * {@link FailurePolicy.Kind#FAIL_FAST} the child that failed the barrier.
     */
    public @Nullable Child firstUnsuccessful() {
        return firstUnsuccessful;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof JoinSummary that
            && rule.equals(that.rule)
            && barrierKey.equals(that.barrierKey)
            && reason == that.reason
            && expected == that.expected
            && succeeded == that.succeeded
            && unsuccessful == that.unsuccessful
            && unsuccessfulResults.equals(that.unsuccessfulResults)
            && Objects.equals(firstUnsuccessful, that.firstUnsuccessful);
    }

    @Override
    public int hashCode() {
        return Objects.hash(rule, barrierKey, reason, expected, succeeded, unsuccessful, unsuccessfulResults, firstUnsuccessful);
    }

    @Override
    public String toString() {
        return "JoinSummary[rule=" + rule + ", barrierKey=" + barrierKey + ", reason=" + reason + ", succeeded=" + succeeded
            + ", unsuccessful=" + unsuccessful + (unsuccessfulResults.isEmpty() ? "" : " " + unsuccessfulResults)
            + ", expected=" + expected + "]";
    }
}
