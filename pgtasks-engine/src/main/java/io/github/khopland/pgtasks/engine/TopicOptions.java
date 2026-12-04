package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Period;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.engine.extension.SettingKey;

/** What differs from the defaults for a topic, or for a group of topics. */
public interface TopicOptions {

    /** The most tasks claimed per batch; 100 by default. */
    TopicOptions batchSize(int tasks);

    /** Batches in flight per topic on one node; 2 by default. */
    TopicOptions concurrency(int batches);

    /** Whether tasks for one identifier may run at once, and which wait for which; {@link Ordering#FIFO} by default. */
    TopicOptions ordering(Ordering ordering);

    /** What a counted failure leads to; {@link Retry#standard()} by default. */
    TopicOptions retry(Retry retry);

    /**
     * How long a batch may run before it is cancelled: decisions made by then stand, and the
     * tasks still being decided fail. 30 minutes by default.
     */
    TopicOptions batchDeadline(Duration deadline);

    /** How often the topic looks for work when no notification wakes it; 30 s by default. */
    TopicOptions pollInterval(Duration interval);

    /** Resources opened once per batch, in this order; see {@link BatchResource}. */
    TopicOptions resources(BatchResource<?>... resources);

    /** An extension's setting; see {@link SettingKey}. */
    <T> TopicOptions set(SettingKey<T> key, T value);

    /** How long finished tasks with this outcome are kept, counted from completion. */
    TopicOptions retain(Outcome outcome, Period period);

    /** Keeps finished tasks with this outcome for good. */
    TopicOptions retainForever(Outcome outcome);

    /**
     * Whether to keep each identifier's latest non-null success output across tasks and pass it to
     * the next claimed task as {@link io.github.khopland.pgtasks.Task#findPreviousOutput()};
     * {@code false} by default.
     */
    default TopicOptions keepLastOutput(boolean keep) {
        throw new UnsupportedOperationException("keepLastOutput is not supported by " + getClass().getName());
    }

    /**
     * Drops finished tasks instead of keeping history: sets retention of {@link Outcome#SUCCEEDED},
     * {@link Outcome#FILTERED}, {@link Outcome#REDUNDANT} and {@link Outcome#RECREATED} to
     * {@link Period#ZERO}, so succeeded and filtered tasks delete their row directly in the
     * completion transaction instead of updating it and waiting for housekeeping.
     * {@link Outcome#FAILED} (discarded dead letters) and {@link Outcome#CANCELLED} are left
     * unchanged: failed and dead-lettered tasks are never auto-deleted on completion.
     */
    default TopicOptions ephemeral() {
        return retain(Outcome.SUCCEEDED, Period.ZERO)
            .retain(Outcome.FILTERED, Period.ZERO)
            .retain(Outcome.REDUNDANT, Period.ZERO)
            .retain(Outcome.RECREATED, Period.ZERO);
    }
}
