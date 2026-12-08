package io.github.khopland.pgtasks;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import org.jspecify.annotations.Nullable;

/** A claimed batch of tasks from one topic. */
public interface Batch<T> {

    /** The topic the tasks were claimed from. */
    TopicRef<T> topic();

    /** The claimed tasks, lowest id first; at most the topic's batch size. */
    List<Task<T>> tasks();

    /** Each task's payload, in the order of {@link #tasks()}. */
    default List<@Nullable T> payloads() {
        return tasks().stream().<@Nullable T>map(Task::payload).toList();
    }

    /** Each task's identifier, in the order of {@link #tasks()}. */
    default List<String> identifiers() {
        return tasks().stream().map(Task::identifier).toList();
    }

    /** The value a batch resource opened for this batch. */
    <R> R resource(BatchResource<R> resource);

    /**
     * When the handler is cancelled unless it returns first: when the batch was claimed plus the
     * topic's {@code batchDeadline}, or later if {@link #extendDeadline extended}.
     */
    Instant deadline();

    /**
     * Gives the batch at least {@code atLeast} more from now before its deadline; see
     * {@link Work#extendDeadline(Duration)}.
     *
     * @return the deadline afterwards
     */
    Instant extendDeadline(Duration atLeast);

    /**
     * Reports how far one of the batch's tasks has got, for a handler that doesn't decide each task
     * through {@link #decide}; see {@link Work#progress(double, String)}. A fraction of null reports
     * only the message.
     */
    void progress(Task<T> task, @Nullable Double fraction, @Nullable String message);

    /**
     * Whether an operator asked one of the batch's tasks to stop, for a handler that doesn't decide
     * each task through {@link #decide}; see {@link Work#cancelRequested()}. Such a handler isn't
     * interrupted, since its thread runs other tasks too: it asks.
     */
    boolean cancelRequested(Task<T> task);

    /**
     * Decides each task in turn. An exception from the decider fails only that task.
     */
    Decisions decide(Decider<T> decider);

    /**
     * Decides up to {@code parallelism} tasks at once, each on a virtual thread of its own, for a
     * decider that waits on something, such as a remote call per task: with {@link #decide} a
     * batch of 100 makes its calls one after another. An exception fails only its task, and the
     * decisions come back in the batch's order. Staged work is per task, as with {@link #decide};
     * anything else the decider shares across tasks must be thread-safe.
     */
    Decisions decideConcurrently(int parallelism, Decider<T> decider);

    /** Decides one task of the batch, for {@link #decide} and {@link #decideConcurrently}. */
    @FunctionalInterface
    interface Decider<T> {
        /** The task's decision; an exception fails only this task. */
        Decision decide(Work<T> task) throws Exception;
    }
}
