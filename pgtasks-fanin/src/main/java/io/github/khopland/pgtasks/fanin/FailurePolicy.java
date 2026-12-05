package io.github.khopland.pgtasks.fanin;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.function.Function;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * What a fan-in join does when a child task finishes without succeeding; set per join with
 * {@link FanIn.JoinOptions#failurePolicy(FailurePolicy)}. The default is {@link #countTerminal()}.
 *
 * <p>A child <em>succeeds</em> when it finishes as {@code SUCCEEDED} or {@code FILTERED} (a filtered
 * child was looked at and found to have nothing to do, which is a fine result for a barrier). It
 * finishes <em>unsuccessfully</em> when it leaves the queue any other way: discarded from the dead
 * letters ({@code DISCARDED}, outcome {@code FAILED}), cancelled ({@code CANCELLED}), expired past its
 * deadline ({@code EXPIRED}), and any finishing result the engine adds later. A child that is still
 * on its way, retrying, delayed, suspended or sitting in the dead letters, hasn't finished and
 * doesn't count yet. A child made {@code REDUNDANT} by a later push of its identifier isn't reported
 * at all: the task that replaced it counts when it finishes.
 */
public final class FailurePolicy {

    /** The kinds of failure policy. */
    public enum Kind {
        /**
         * Only children that succeed count: the join is pushed once {@code expected} children have
         * succeeded. A child that finishes unsuccessfully is recorded but leaves the barrier open,
         * until an operator triggers or discards it, or the barrier TTL drops it.
         */
        WAIT,
        /**
         * The first child that finishes unsuccessfully closes the barrier and pushes the failure
         * task instead of the join, exactly once; later children of the barrier are ignored. If
         * every child succeeds, the join is pushed as usual.
         */
        FAIL_FAST,
        /**
         * Every child that finishes counts, succeeded or not: once {@code expected} children have
         * finished, the join is pushed with a {@link JoinSummary} of how many succeeded and how the
         * others ended, for the join to decide what to do.
         */
        COUNT_TERMINAL;

        /** The kind as shown in the operator view, such as {@code count-terminal}. */
        public String label() {
            return name().toLowerCase(Locale.ROOT).replace('_', '-');
        }
    }

    private static final FailurePolicy WAIT = new FailurePolicy(Kind.WAIT, null);
    private static final FailurePolicy COUNT_TERMINAL = new FailurePolicy(Kind.COUNT_TERMINAL, null);

    private final Kind kind;
    private final @Nullable Failure<?> failure;

    private FailurePolicy(Kind kind, @Nullable Failure<?> failure) {
        this.kind = kind;
        this.failure = failure;
    }

    /** {@link Kind#WAIT}: only succeeded children count; one that doesn't succeed holds the barrier open. */
    public static FailurePolicy waitForSuccess() {
        return WAIT;
    }

    /**
     * {@link Kind#COUNT_TERMINAL}: every finished child counts, and the join's {@link JoinSummary}
     * tells how many succeeded. The default.
     */
    public static FailurePolicy countTerminal() {
        return COUNT_TERMINAL;
    }

    /**
     * {@link Kind#FAIL_FAST}: the first child that finishes unsuccessfully pushes a task to
     * {@code failureTopic} instead of the join, with the barrier key as its identifier and the
     * payload {@code failurePayload} builds from the barrier's {@link JoinSummary} (whose
     * {@link JoinSummary#firstUnsuccessful()} is the child that failed it).
     */
    public static <F> FailurePolicy failFast(TopicRef<F> failureTopic, Function<JoinSummary, F> failurePayload) {
        return new FailurePolicy(Kind.FAIL_FAST, new Failure<>(
            Objects.requireNonNull(failureTopic, "failureTopic"),
            Objects.requireNonNull(failurePayload, "failurePayload")));
    }

    /** Which policy this is. */
    public Kind kind() {
        return kind;
    }

    /** The topic a {@link Kind#FAIL_FAST} policy pushes its failure task to, or null for the others. */
    public @Nullable TopicRef<?> failureTopic() {
        return failure == null ? null : failure.topic();
    }

    @Nullable Failure<?> failure() {
        return failure;
    }

    @Override
    public String toString() {
        return failure == null ? kind.label() : kind.label() + " -> " + failure.topic().name();
    }

    /** The failure task a {@link Kind#FAIL_FAST} policy pushes. */
    record Failure<F>(TopicRef<F> topic, Function<JoinSummary, F> payload) {

        void push(ExtensionContext context, StoreTransaction tx, String ruleName, JoinSummary summary,
                  @Nullable Long parentId, @Nullable Long rootId) {
            F value = payload.apply(summary);
            Creation<F> creation = Creation.of(summary.barrierKey(), value)
                .withDedupKey("fanin-failed:" + ruleName + ":" + summary.barrierKey());
            context.tasks(tx, parentId, rootId).push(topic, Insertion.APPEND, List.of(creation));
        }
    }
}
