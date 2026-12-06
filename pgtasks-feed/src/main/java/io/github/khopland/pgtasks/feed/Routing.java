package io.github.khopland.pgtasks.feed;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;

/**
 * Turns a feed entry into tasks: none, to skip it, or any number, in any of the topics the feed
 * {@linkplain Feed.Builder#routing declares}. They are pushed in the transaction that moves the
 * feed's cursor past the entry, in the order they were routed.
 *
 * @param <E> an entry of the feed
 */
@FunctionalInterface
public interface Routing<E> {

    /** Routes one entry; throwing fails the whole page, which is read again after a backoff. */
    void route(E entry, Out out) throws Exception;

    /** Where an entry's tasks go. */
    interface Out {

        /** Pushes a task, appended. */
        default <P> void push(TopicRef<P> topic, Creation<P> creation) {
            push(topic, Insertion.APPEND, creation);
        }

        /** Pushes a task with an insertion policy. */
        <P> void push(TopicRef<P> topic, Insertion insertion, Creation<P> creation);
    }
}
