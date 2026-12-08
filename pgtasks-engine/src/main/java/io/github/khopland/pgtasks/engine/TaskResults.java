package io.github.khopland.pgtasks.engine;

import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.extension.Awaiters;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

/**
 * Who on this node waits for which task to finish, and the engine's {@value #CHANNEL} channel
 * that tells them: a batch's completion names on it those of its tasks that were pushed
 * {@linkplain io.github.khopland.pgtasks.Creation#awaited() awaited} and are done, and every
 * awaited task is looked at again on each heartbeat, for a message lost or a task that ended
 * another way.
 */
final class TaskResults {

    /** The engine's channel for awaited tasks that finished; its payload is their ids, comma-separated. */
    static final String CHANNEL = "result";

    /** Postgres refuses a payload of 8000 bytes or more: a message holds at most this many characters of ids. */
    private static final int MAX_PAYLOAD = 7_000;

    private final TaskStore store;
    private final BooleanSupplier running;
    /** A task that no longer exists is told with an empty view. */
    private final Awaiters<Long, Optional<TaskView>> awaiters;

    TaskResults(TaskStore store, BooleanSupplier running) {
        this.store = store;
        this.running = running;
        this.awaiters = new Awaiters<>(this::find);
    }

    /** The task once it has finished or been dead-lettered; see {@link io.github.khopland.pgtasks.Tasks#result}. */
    CompletableFuture<TaskView> await(long taskId) {
        requireRunning("task " + taskId);
        CompletableFuture<Optional<TaskView>> found = awaiters.await(taskId);
        CompletableFuture<TaskView> result = found.thenApply(view -> view.orElseThrow(() -> new NoSuchElementException(
            "There is no task " + taskId + ": it never existed, or its history was purged before it was looked at")));
        // Cancelling the caller's future ends the wait it hangs on.
        var _ = result.whenComplete((view, failure) -> found.cancel(false));
        return result;
    }

    /** Throws unless the engine runs on this node, listening for tasks that finish. */
    void requireRunning(String task) {
        if (!running.getAsBoolean()) {
            throw new IllegalStateException("The engine isn't running on this node, so it can't hear when " + task
                + " finishes: start it to await tasks");
        }
    }

    /** The channel's reload: the tasks named, or every awaited one when anything may have finished. */
    void reload(Set<String> payloads) {
        if (awaiters.isEmpty()) {
            return;
        }
        if (payloads.isEmpty()) {
            awaiters.lookAll();
            return;
        }
        Set<Long> ids = new LinkedHashSet<>();
        for (String payload : payloads) {
            for (String id : payload.split(",", -1)) {
                try {
                    ids.add(Long.parseLong(id));
                } catch (NumberFormatException e) {
                    // Not one of ours: look at everyone, rather than miss one.
                    awaiters.lookAll();
                    return;
                }
            }
        }
        awaiters.look(ids);
    }

    private Map<Long, Optional<TaskView>> find(Set<Long> ids) throws Exception {
        return EngineCore.transact(store, transaction -> {
            Map<Long, Optional<TaskView>> done = new HashMap<>();
            for (long id : ids) {
                Optional<TaskView> view = store.find(transaction, id);
                if (view.isEmpty() || done(view.get())) {
                    done.put(id, view);
                }
            }
            return done;
        });
    }

    /** Whether a waiter is done with the task: it finished, or was dead-lettered. */
    static boolean done(TaskView task) {
        return task.finished() || task.queueState() == QueueState.DEAD_LETTER;
    }

    /** Tells every node, once the transaction commits, that these awaited tasks are done. */
    static void announce(TaskStore store, StoreTransaction transaction, Collection<Long> taskIds) throws SQLException {
        StringBuilder payload = new StringBuilder();
        for (long id : taskIds) {
            String next = Long.toString(id);
            if (!payload.isEmpty() && payload.length() + 1 + next.length() > MAX_PAYLOAD) {
                store.send(transaction, CHANNEL, payload.toString());
                payload.setLength(0);
            }
            if (!payload.isEmpty()) {
                payload.append(',');
            }
            payload.append(next);
        }
        if (!payload.isEmpty()) {
            store.send(transaction, CHANNEL, payload.toString());
        }
    }
}
