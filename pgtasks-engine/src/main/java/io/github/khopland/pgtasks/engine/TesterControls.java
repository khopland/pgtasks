package io.github.khopland.pgtasks.engine;

import java.util.List;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;

/**
 * What a {@link TaskTester} changes on one engine's workers, for a test, and only in this node's
 * memory: the topics whose workers don't claim for now, and the batches whose completion is thrown
 * away just before it commits. Outside a tester, nothing is held and nothing is lost.
 */
final class TesterControls {

    /** The topics held back now; null while none is. */
    private volatile @Nullable Predicate<String> held;
    /** The completions to throw away; null for none. */
    private volatile @Nullable BiPredicate<String, List<Long>> lost;

    /** Whether this node's worker for the topic holds back its claims now. */
    boolean holds(String topic) {
        Predicate<String> topics = held;
        return topics != null && topics.test(topic);
    }

    /** Holds back the claims of the topics this accepts, or of none if null; returns what was held before. */
    @Nullable Predicate<String> hold(@Nullable Predicate<String> topics) {
        Predicate<String> before = held;
        held = topics;
        return before;
    }

    /**
     * Whether the completion of a batch of these tasks, which ran, is to be thrown away just before
     * it commits. Asked once per completion, before its transaction, so a policy may count.
     */
    boolean losesCompletion(String topic, List<Long> taskIds) {
        BiPredicate<String, List<Long>> completions = lost;
        return completions != null && completions.test(topic, taskIds);
    }

    /** Throws away the completions this accepts. */
    void lose(BiPredicate<String, List<Long>> completions) {
        lost = completions;
    }

    /** Thrown inside a completion's transaction to roll it back, as if the node had died just before the commit. */
    static final class LostCompletion extends RuntimeException {

        private static final long serialVersionUID = 1L;

        LostCompletion() {
            super("A TaskTester threw this completion away before it committed", null, false, false);
        }
    }
}
