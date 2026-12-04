package io.github.khopland.pgtasks;

import java.util.List;
import java.util.function.BinaryOperator;

/** Pushes tasks. Which transaction the push joins depends on how the writer was obtained. */
public interface TaskWriter {

    /** Pushes one task, appended; see {@link #push(TopicRef, Insertion, List)}. */
    default <T> Pushed push(TopicRef<T> topic, String identifier, T payload) {
        return push(topic, Insertion.APPEND, List.of(Creation.of(identifier, payload))).getFirst();
    }

    /** Pushes one task with an insertion policy; see {@link #push(TopicRef, Insertion, List)}. */
    default <T> Pushed push(TopicRef<T> topic, String identifier, T payload, Insertion insertion) {
        return push(topic, insertion, List.of(Creation.of(identifier, payload))).getFirst();
    }

    /** Pushes one creation, with its delay, priority, dedup key or headers; see {@link #push(TopicRef, Insertion, List)}. */
    default <T> Pushed push(TopicRef<T> topic, Insertion insertion, Creation<T> creation) {
        return push(topic, insertion, List.of(creation)).getFirst();
    }

    /** Pushes all creations in one statement, in order. Returns one result per creation. */
    <T> List<Pushed> push(TopicRef<T> topic, Insertion insertion, List<Creation<T>> creations);

    /**
     * Replaces the latest waiting ({@code ready}, {@code scheduled}, or {@code retrying}) task for
     * {@code identifier} in place, or queues a new one if none is waiting; see
     * {@link #coalesce(TopicRef, List)}.
     */
    default <T> Pushed coalesce(TopicRef<T> topic, String identifier, T payload) {
        return coalesce(topic, Creation.of(identifier, payload));
    }

    /**
     * Replaces the latest waiting ({@code ready}, {@code scheduled}, or {@code retrying}) task for
     * the creation's identifier in place, or queues a new one if none is waiting; see
     * {@link #coalesce(TopicRef, List)}.
     */
    default <T> Pushed coalesce(TopicRef<T> topic, Creation<T> creation) {
        return coalesce(topic, List.of(creation)).getFirst();
    }

    /**
     * For each creation, replaces the latest waiting ({@code ready}, {@code scheduled}, or
     * {@code retrying}) task for its identifier in place (reporting {@link Pushed.Status#COALESCED}
     * with that task's id), or queues a new task if none is waiting (reporting
     * {@link Pushed.Status#QUEUED}). Active, suspended and dead-lettered tasks are never modified:
     * when only an active task exists, a fresh waiting follow-up is queued behind it. Consecutive
     * creations with the same identifier in one call are folded in input order without creating
     * redundant rows.
     */
    default <T> List<Pushed> coalesce(TopicRef<T> topic, List<Creation<T>> creations) {
        throw new UnsupportedOperationException("coalesce is not supported by " + getClass().getName());
    }

    /**
     * Merges {@code payload} into the latest waiting task for {@code identifier} in place, or
     * queues a new one if none is waiting; see {@link #merge(TopicRef, List, BinaryOperator)}.
     */
    default <T> Pushed merge(TopicRef<T> topic, String identifier, T payload, BinaryOperator<T> merger) {
        return merge(topic, Creation.of(identifier, payload), merger);
    }

    /**
     * Locks the identifier inside the transaction, decodes the latest waiting task's payload (if
     * any), applies {@code merger} to {@code (existing, incoming.payload())}, and updates that
     * waiting task in place — or queues a new task if none is waiting; see
     * {@link #merge(TopicRef, List, BinaryOperator)}.
     */
    default <T> Pushed merge(TopicRef<T> topic, Creation<T> incoming, BinaryOperator<T> merger) {
        return merge(topic, List.of(incoming), merger).getFirst();
    }

    /**
     * For each creation in input order, locks its identifier inside the transaction and merges its
     * payload with the latest waiting ({@code ready}, {@code scheduled}, or {@code retrying}) task
     * using {@code merger} (updating it in place with {@link Pushed.Status#COALESCED}), or queues a
     * new task if none is waiting ({@link Pushed.Status#QUEUED}). Repeated identifiers in one call
     * are folded in input order through {@code merger}. Active, suspended and dead-lettered tasks
     * are never touched. If {@code merger} throws, nothing is written and the exception propagates.
     */
    default <T> List<Pushed> merge(TopicRef<T> topic, List<Creation<T>> creations, BinaryOperator<T> merger) {
        throw new UnsupportedOperationException("merge is not supported by " + getClass().getName());
    }
}
