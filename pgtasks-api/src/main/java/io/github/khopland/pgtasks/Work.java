package io.github.khopland.pgtasks;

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
