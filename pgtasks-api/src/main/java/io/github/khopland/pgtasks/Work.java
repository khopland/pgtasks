package io.github.khopland.pgtasks;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * One task inside {@link Batch#decide}: read it, and stage downstream work that is
 * committed together with the batch's completion, but only if this task's final decision
 * continues.
 */
public interface Work<T> {

    /** The task being decided. */
    Task<T> task();

    /** The task's id; see {@link Task#id()}. */
    default long id() {
        return task().id();
    }

    /** The task's identifier, the application's key; see {@link Task#identifier()}. */
    default String identifier() {
        return task().identifier();
    }

    /** The task's decoded payload; see {@link Task#payload()}. */
    default @Nullable T payload() {
        return task().payload();
    }

    /** The counted attempt this claim belongs to, from 1; see {@link Task#attempt()}. */
    default int attempt() {
        return task().attempt();
    }

    /** A key that stays the same across retries of the task, for external effects; see {@link Task#idempotencyKey()}. */
    default String idempotencyKey() {
        return task().idempotencyKey();
    }

    /** The latest non-null output from a previous succeeded task for this identifier, if kept; see {@link Task#findPreviousOutput()}. */
    default Optional<String> findPreviousOutput() {
        return task().findPreviousOutput();
    }

    /** When this task was set to expire if not started in time, if any; see {@link Task#findExpiresAt()}. */
    default Optional<Instant> findExpiresAt() {
        return task().findExpiresAt();
    }

    /** The group the task was pushed in for fair claiming, if any; see {@link Task#findGroup()}. */
    default Optional<String> findGroup() {
        return task().findGroup();
    }

    /**
     * Reports how far the task has got, for operators: the dashboard and {@code admin().find(id)}
     * show it while the task runs. Call it as often as is handy: it only records the latest report
     * in memory, and the engine writes each running task's latest one at most about once a second,
     * all of a node's tasks in one statement, so a report costs no write of its own.
     *
     * @param fraction how much is done, from 0 to 1
     * @param message  what it is doing, such as {@code "page 12/30"}, or null; at most 1,000
     *                 characters are kept
     */
    void progress(double fraction, @Nullable String message);

    /** Reports what the task is doing when it can't say how much is done; see {@link #progress(double, String)}. */
    void progress(String message);

    /**
     * Whether an operator asked this task to stop while it runs ({@code admin().cancelRunning},
     * or cancel on the dashboard). The engine also interrupts the thread running this task's
     * handler, so a handler blocked in a call that honours interrupts stops at once; one that works
     * in a loop checks this between steps. However the handler then ends, by returning or by
     * throwing, the task finishes as {@link Outcome#CANCELLED} and nothing downstream runs. A
     * handler that ignores the request runs to its end and is recorded as cancelled all the same.
     */
    boolean cancelRequested();

    /**
     * When the handler of this task's batch is cancelled unless it returns first: when the claim
     * began plus the topic's {@code batchDeadline}, or later if {@link #extendDeadline extended}.
     * The deadline belongs to the batch: every task claimed with this one shares it.
     */
    Instant deadline();

    /**
     * Gives this task's batch at least {@code atLeast} more from now before its deadline, for a
     * task that is making progress but needs longer than the topic's {@code batchDeadline}. The
     * deadline only ever moves later, and it moves for the whole batch. The claim needs no
     * extending: the node keeps it as long as it heartbeats. If every task of a topic takes
     * this long, raise the topic's {@code batchDeadline} instead; extending suits a task that
     * only sometimes runs long, or that can tell how much time it still needs. Once the deadline
     * has passed, extending changes nothing: the handler is already being cancelled.
     *
     * @return the batch's deadline afterwards
     */
    Instant extendDeadline(Duration atLeast);

    /** Stages a downstream task, appended; see {@link #push(TopicRef, Insertion, Creation)}. */
    default <C> void push(TopicRef<C> topic, String identifier, C payload) {
        push(topic, Insertion.APPEND, Creation.of(identifier, payload));
    }

    /** Stages a downstream task with an insertion policy; see {@link #push(TopicRef, Insertion, Creation)}. */
    default <C> void push(TopicRef<C> topic, String identifier, C payload, Insertion insertion) {
        push(topic, insertion, Creation.of(identifier, payload));
    }

    /**
     * Stages a downstream task. It is written in the transaction that records this batch's
     * completion, and only if this task's final decision continues ({@link Decision#continues()}),
     * so it exists exactly when the task succeeded. The topic must be registered or declared with
     * {@code pushesTo}.
     */
    <C> void push(TopicRef<C> topic, Insertion insertion, Creation<C> creation);

    /** Stages a coalesced downstream task; see {@link Insertion#COALESCE}. */
    default <C> void coalesce(TopicRef<C> topic, String identifier, C payload) {
        push(topic, Insertion.COALESCE, Creation.of(identifier, payload));
    }

    /** Stages a coalesced downstream creation; see {@link Insertion#COALESCE}. */
    default <C> void coalesce(TopicRef<C> topic, Creation<C> creation) {
        push(topic, Insertion.COALESCE, creation);
    }
}
