package io.github.khopland.pgtasks;

import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import io.github.khopland.pgtasks.admin.TaskView;

import org.jspecify.annotations.Nullable;

/**
 * Transaction-aware enqueue. Choose explicitly whether the push joins a transaction:
 *
 * <pre>{@code
 * tasks.push(ASSESSMENT, id, request);                 // joins the current transaction, throws if there is none
 * tasks.on(connection).push(ASSESSMENT, id, request);  // joins the transaction on this connection
 * tasks.independently().push(ASSESSMENT, id, request); // commits on its own; the only call that does
 * }</pre>
 *
 * Workers are woken once the transaction commits. A rollback removes the tasks and the wake-up.
 *
 * <p>To get a task's result back, wait for it to finish on whichever node runs it:
 *
 * <pre>{@code
 * String receipt = tasks.pushAndAwait(INVOICES, id, invoice, Duration.ofSeconds(30)); // its handler's output
 *
 * Pushed pushed = tasks.push(INVOICES, Insertion.APPEND, Creation.of(id, invoice).awaited()); // in your transaction
 * // once it has committed:
 * TaskView done = tasks.result(pushed.id()).get(30, TimeUnit.SECONDS);
 * }</pre>
 */
public interface Tasks extends TaskWriter {

    /**
     * A writer on an explicit JDBC connection, for example a feed that advances its pointer in
     * the same commit. The connection must not be in auto-commit mode.
     *
     * <p>The engine doesn't see this transaction commit, so the push wakes workers from inside it,
     * as a {@code NOTIFY} at its commit. Postgres serializes the commits of every transaction that
     * notifies, so with many such transactions at once, prefer {@link #push} in a bound
     * transaction: the engine then notifies after the commit, outside it.
     */
    TaskWriter on(Connection connection);

    /** A writer that opens, commits and closes its own transaction for every push. */
    TaskWriter independently();

    /**
     * Pushes one task in a transaction of its own, as {@link #independently()} does, and waits
     * for it to finish; see {@link #pushAndAwait(TopicRef, Creation, Duration)}.
     */
    default <T> @Nullable String pushAndAwait(TopicRef<T> topic, String identifier, T payload, Duration timeout)
        throws TaskFailedException, TimeoutException, InterruptedException {
        return pushAndAwait(topic, Creation.of(identifier, payload), timeout);
    }

    /**
     * Pushes one task in a transaction of its own, as {@link #independently()} does, appended and
     * {@linkplain Creation#awaited() awaited}, and waits for it to finish on whichever node runs
     * it. Returns the output its handler gave ({@link Decision#success(String)}), or null if it
     * gave none or {@linkplain Decision#filtered filtered} the task. A retry, a delay or a
     * suspension keeps it waiting.
     *
     * <p>It blocks the calling thread: don't call it from a handler for a task its own topic
     * runs, as the wait may hold the very slot the task needs.
     *
     * @throws TaskFailedException   if the task was dead-lettered, cancelled, discarded or expired
     * @throws TimeoutException      if it didn't finish in time; it still runs
     * @throws IllegalStateException if the engine isn't running on this node, so it can't hear
     *                               when the task finishes, or the push stored no task, as for
     *                               a {@linkplain Creation#withDedupKey dedup key} already taken
     */
    <T> @Nullable String pushAndAwait(TopicRef<T> topic, Creation<T> creation, Duration timeout)
        throws TaskFailedException, TimeoutException, InterruptedException;

    /**
     * The task once it has finished, or has been dead-lettered, on any node; read
     * {@link TaskView#outcome()}, {@link TaskView#output()} and {@link TaskView#error()} from it.
     * A task pushed {@linkplain Creation#awaited() awaited} is heard of as soon as its handler's
     * result commits; any other, and one that ends another way, such as cancelled by an operator
     * or dead-lettered after its completion failed, is noticed at this node's next heartbeat.
     * Cancelling the future ends the wait.
     *
     * <p>The future fails with {@link java.util.NoSuchElementException} if the task doesn't exist,
     * or no longer does, its history purged by retention before anyone looked.
     *
     * @throws IllegalStateException if the engine isn't running on this node
     */
    CompletableFuture<TaskView> result(long taskId);
}
