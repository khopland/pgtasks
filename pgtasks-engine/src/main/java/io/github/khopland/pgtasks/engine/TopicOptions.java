package io.github.khopland.pgtasks.engine;

import java.time.Duration;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.engine.extension.SettingKey;

/** What differs from the defaults for a topic, or for a group of topics. */
public interface TopicOptions {

    /** The most tasks claimed per batch; 100 by default. */
    TopicOptions batchSize(int tasks);

    /** Batches in flight per topic on one node; 2 by default. */
    TopicOptions concurrency(int batches);

    /** Whether tasks for one identifier may run at once, and which wait for which; {@link Ordering#FIFO} by default. */
    TopicOptions ordering(Ordering ordering);

    /**
     * The most tasks of one {@linkplain io.github.khopland.pgtasks.Creation#group() group}, such
     * as one tenant's, that may run at once across every node; no cap by default. A claim passes
     * over a group that is at its cap and takes from the others, so a tenant that pushes a burst
     * runs at most this many of its tasks at a time. Tasks without a group are never capped.
     *
     * @throws IllegalArgumentException if {@code tasks} is less than 1
     */
    TopicOptions maxActivePerGroup(int tasks);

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
    TopicOptions retain(Outcome outcome, Retention retention);

    /** Keeps finished tasks with this outcome for good. */
    TopicOptions retainForever(Outcome outcome);

    /**
     * Marks this topic as ephemeral: sets {@link Retention#none()} on {@link Outcome#SUCCEEDED},
     * {@link Outcome#FILTERED}, {@link Outcome#REDUNDANT}, and {@link Outcome#EXPIRED} so normal
     * completions, filters, supersedes, and expirations skip the history table entirely.
     * {@link Outcome#FAILED} and {@link Outcome#CANCELLED} keep their configured retention.
     */
    TopicOptions ephemeral();

    /**
     * Whether to keep each identifier's latest non-null success output across tasks and pass it to
     * the next claimed task as {@link io.github.khopland.pgtasks.Task#findPreviousOutput()};
     * {@code false} by default.
     */
    TopicOptions keepLastOutput(boolean keep);

    /**
     * How long an idle identifier's carried-over last output ({@link #keepLastOutput}) is kept
     * before housekeeping deletes it, counted from the last update; {@link Retention#forever()} by
     * default. Set a finite duration (such as {@link Retention#ofDays(long)}) on high-cardinality
     * topics to keep {@code identifier_state} bounded.
     *
     * @throws IllegalArgumentException if {@code retention} is {@link Retention#none()}
     */
    TopicOptions lastOutputRetention(Retention retention);
}
