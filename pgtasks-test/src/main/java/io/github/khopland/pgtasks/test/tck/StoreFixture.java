package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.IntStream;

import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TaskStore.ClaimedTask;
import io.github.khopland.pgtasks.spi.TaskStore.Completion;
import io.github.khopland.pgtasks.spi.TaskStore.NewTask;
import io.github.khopland.pgtasks.spi.TaskStore.Resolution;
import io.github.khopland.pgtasks.spi.TaskStore.WaitState;

import org.jspecify.annotations.Nullable;

/**
 * Drives a task store for the TCK, each call in its own committed transaction. A store's test
 * provides the store and a way to move its time forward.
 */
public abstract class StoreFixture implements AutoCloseable {

    /** The store under test. */
    public abstract TaskStore store();

    /**
     * Moves the store's time forward: due times, heartbeats and leases all see the
     * jump. Postgres backdates its timestamps; the in-memory store advances its clock.
     */
    public abstract void advance(Duration duration) throws Exception;

    @Override
    public void close() {
    }

    /** Work in a store transaction; see {@link #inTransaction}. */
    @FunctionalInterface
    public interface Work<T extends @Nullable Object> {
        /** Runs in the transaction. */
        T run(StoreTransaction transaction) throws SQLException;
    }

    /** Runs the work in a transaction of its own and commits it. */
    public <T extends @Nullable Object> T inTransaction(Work<T> work) throws SQLException {
        try (StoreTransaction transaction = store().begin()) {
            T result = work.run(transaction);
            transaction.commit();
            return result;
        }
    }

    /** Registers a topic and returns its id. */
    public int topic(String name) throws SQLException {
        return inTransaction(transaction -> store().createTopic(transaction, name));
    }

    /** Registers a node without an expiry of its own and returns its id. */
    public int node(String name) throws SQLException {
        return inTransaction(transaction -> store().registerNode(transaction, name, "test", null));
    }

    /** A node that counts as dead once it has gone {@code expiry} without a heartbeat, whoever requeues its tasks. */
    public int node(String name, Duration expiry) throws SQLException {
        return inTransaction(transaction -> store().registerNode(transaction, name, "test", expiry));
    }

    /** Whether the node is registered, and so heartbeat. */
    public boolean heartbeat(int node) throws SQLException {
        return inTransaction(transaction -> store().heartbeat(transaction, node));
    }

    /** The id of a task the push stored, as queued or redundant. */
    public static long id(Pushed pushed) {
        return Objects.requireNonNull(pushed.id(), () -> pushed + " stored no task");
    }

    /** A task ready at once, with the payload {@code payload-<identifier>}. */
    public static NewTask task(String identifier) {
        return NewTask.of(identifier, "payload-" + identifier, null);
    }

    /** A task that waits this long from the push. */
    public static NewTask delayed(String identifier, Duration delay) {
        return NewTask.builder(identifier).delay(delay).build();
    }

    /** A task due at a time, by the store's clock. */
    public static NewTask at(String identifier, Instant runAt) {
        return NewTask.builder(identifier).runAt(runAt).build();
    }

    /** A task pushed suspended. */
    public static NewTask suspended(String identifier) {
        return NewTask.builder(identifier).suspended(true).build();
    }

    /** A task with this priority. */
    public static NewTask prioritized(String identifier, int priority) {
        return NewTask.builder(identifier).priority(priority).build();
    }

    /** A task with this dedup key. */
    public static NewTask deduplicated(String identifier, String key) {
        return NewTask.builder(identifier).dedupKey(key).build();
    }

    /** {@code count} tasks, identified {@code <prefix>0} on. */
    public static NewTask[] many(String prefix, int count) {
        return IntStream.range(0, count).mapToObj(index -> task(prefix + index)).toArray(NewTask[]::new);
    }

    /** Pushes the tasks in one call and commits. */
    public List<Pushed> push(int topic, Insertion insertion, NewTask... tasks) throws SQLException {
        return inTransaction(transaction -> store().push(transaction, TaskStore.PushRequest.of(topic, insertion, List.of(tasks))));
    }

    /** Appends one ready task and returns its id. */
    public long push(int topic, String identifier) throws SQLException {
        return id(push(topic, Insertion.APPEND, task(identifier)).getFirst());
    }

    /** Claims up to {@code limit} tasks under the ordering and commits. */
    public List<ClaimedTask> claim(int topic, int node, Ordering ordering, int limit) throws SQLException {
        return inTransaction(transaction -> store().claim(transaction, TaskStore.ClaimRequest.of(topic, node, ordering, limit)).tasks());
    }

    /** Makes this claim and commits. */
    public TaskStore.Claim claim(TaskStore.ClaimRequest request) throws SQLException {
        return inTransaction(transaction -> store().claim(transaction, request));
    }

    /** A ready task in this group, with the payload {@code payload-<identifier>}. */
    public static NewTask grouped(String identifier, @Nullable String group) {
        return NewTask.builder(identifier).payload("payload-" + identifier, null).group(group).build();
    }

    /** Claims up to 100 tasks, first in first out. */
    public List<ClaimedTask> claim(int topic, int node) throws SQLException {
        return claim(topic, node, Ordering.FIFO, 100);
    }

    /** Completes one claimed task and commits. */
    public void complete(int topic, int node, ClaimedTask task, Resolution resolution) throws SQLException {
        inTransaction(transaction -> {
            store().complete(transaction, TaskStore.CompleteRequest.of(topic, node, List.of(completion(task, resolution))));
            return null;
        });
    }

    /** The completion of a claimed task, fenced by its claim. */
    public static Completion completion(ClaimedTask task, Resolution resolution) {
        return Completion.of(task, resolution);
    }

    /** Requeues expired tasks as ready, without counting the expiry against them. */
    public List<Integer> requeueExpired(int node, Duration expiry) throws SQLException {
        return requeueExpired(node, expiry, TaskStore.Expiries.UNCOUNTED);
    }

    /** Requeues the expired nodes' tasks as {@code expiries} says, and returns the topics affected. */
    public List<Integer> requeueExpired(int node, Duration expiry, TaskStore.Expiries expiries) throws SQLException {
        return inTransaction(transaction -> store().requeueExpired(transaction, node, expiry, expiries));
    }

    /** Promotes what is due and returns the topics that got work. */
    public List<Integer> promoteDue() throws SQLException {
        return inTransaction(transaction -> store().promoteDue(transaction, 1000)).topics();
    }

    /** Finished: succeeded. */
    public static Resolution succeeded() {
        return Resolution.Finished.of(Outcome.SUCCEEDED, null);
    }

    /** Finished: filtered, for this reason. */
    public static Resolution filtered(String reason) {
        return Resolution.Finished.of(Outcome.FILTERED, reason);
    }

    /** A counted failure that backs off this long. */
    public static Resolution retrying(Duration delay) {
        return Resolution.Waiting.of(WaitState.RETRYING, delay, true, "{\"message\":\"boom\"}");
    }

    /** A counted failure that dead-letters the task. */
    public static Resolution deadLetter() {
        return Resolution.Waiting.of(WaitState.DEAD_LETTER, null, true, "{\"message\":\"gave up\"}");
    }

    /** Suspended, until released. */
    public static Resolution suspension() {
        return Resolution.Waiting.of(WaitState.SUSPENDED, null, false, null);
    }

    /** Runs again after this delay, without counting an attempt. */
    public static Resolution later(Duration delay) {
        return Resolution.Waiting.of(WaitState.SCHEDULED, delay, false, null);
    }

    /** A failure that doesn't count an attempt, such as one the retry policy lists in {@code notCounting}. */
    public static Resolution uncountedRetry(Duration delay) {
        return Resolution.Waiting.of(WaitState.RETRYING, delay, false, null);
    }

    /** The task as an operator sees it, if the store has it. */
    public Optional<TaskView> view(long task) throws SQLException {
        return inTransaction(transaction -> store().find(transaction, task));
    }

    /** The state as pgtasks.task_view shows it, or null if the task is gone. */
    public @Nullable String state(long task) {
        try {
            return view(task).map(TaskView::state).orElse(null);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The task's attempt; fails if the store doesn't have it. */
    public int attempt(long task) {
        try {
            return view(task).orElseThrow().attempt();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The topic's unfinished tasks per state, counted now. */
    public QueueCounts counts(int topic) throws SQLException {
        return inTransaction(transaction -> store().count(transaction, topic));
    }

    /** The ids of the claimed tasks, in order. */
    public static List<Long> ids(List<ClaimedTask> tasks) {
        return tasks.stream().map(ClaimedTask::id).toList();
    }
}
