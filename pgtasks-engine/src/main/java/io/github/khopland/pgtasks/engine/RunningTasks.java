package io.github.khopland.pgtasks.engine;

import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The tasks this node's handlers run now: their progress, written for every one of them together
 * at most once a {@link #WRITE_INTERVAL}, and the operators' requests that they stop, heard on the
 * engine's {@value #CHANNEL} channel and looked for on each heartbeat, for a message lost.
 */
final class RunningTasks {

    private static final Logger LOGGER = LoggerFactory.getLogger(RunningTasks.class);

    /** The engine's channel for requests that running tasks stop; its payload is their ids, comma-separated. */
    static final String CHANNEL = "cancel";

    /** How often, at most, this node writes its tasks' progress: however often handlers report, one statement in each. */
    static final Duration WRITE_INTERVAL = Duration.ofSeconds(1);

    /** Postgres refuses a payload of 8000 bytes or more: a message holds at most this many characters of ids. */
    private static final int MAX_PAYLOAD = 7_000;

    private final TaskStore store;
    private final IntSupplier nodeId;
    private final Map<Long, RunningTask> tasks = new ConcurrentHashMap<>();
    private final Coalesced writes;

    RunningTasks(TaskStore store, IntSupplier nodeId, Supplier<Thread.Builder> threads) {
        this.store = store;
        this.nodeId = nodeId;
        this.writes = new Coalesced("progress", "progress of running tasks", this::write, threads);
    }

    /** A claimed task whose batch starts on this node. */
    RunningTask add(int topicId, TaskStore.ClaimedTask claim, BatchDeadline deadline) {
        RunningTask task = new RunningTask(topicId, claim.id(), claim.claim(), deadline, writes::request);
        tasks.put(claim.id(), task);
        return task;
    }

    /** The task's batch has ended on this node. */
    void remove(RunningTask task) {
        tasks.remove(task.taskId(), task);
    }

    /** The task, if its batch runs on this node now. */
    @Nullable RunningTask get(long taskId) {
        return tasks.get(taskId);
    }

    /** Asks the tasks among these that run here to stop. */
    void cancel(Collection<Long> taskIds) {
        for (long id : taskIds) {
            RunningTask task = tasks.get(id);
            if (task != null && task.requestCancel()) {
                LOGGER.info("An operator asked task {} to stop; its handler is told", id);
            }
        }
    }

    /**
     * The channel's reload: the tasks a message named, or, when anything may have changed (a
     * heartbeat, a lost connection), every task this node runs that an operator asked to stop.
     */
    void reload(Set<String> payloads) throws Exception {
        if (tasks.isEmpty()) {
            return;
        }
        List<Long> ids = new ArrayList<>();
        boolean everything = payloads.isEmpty();
        for (String payload : payloads) {
            for (String id : payload.split(",", -1)) {
                try {
                    ids.add(Long.parseLong(id));
                } catch (NumberFormatException e) {
                    // Not one of ours: ask the store, rather than miss one.
                    everything = true;
                }
            }
        }
        if (everything) {
            int node = nodeId.getAsInt();
            ids = EngineCore.transact(store, transaction -> store.cancelRequests(transaction, node));
        }
        cancel(ids);
    }

    /** Writes the latest report of each task that has one, then waits a while, so reports meanwhile go in the next write. */
    private void write() throws Exception {
        List<TaskStore.ProgressReport> reports = new ArrayList<>();
        for (RunningTask task : tasks.values()) {
            TaskStore.ProgressReport report = task.takeReport();
            if (report != null) {
                reports.add(report);
            }
        }
        if (!reports.isEmpty()) {
            int node = nodeId.getAsInt();
            try {
                EngineCore.transact(store, transaction -> store.recordProgress(transaction, node, reports));
            } catch (Exception e) {
                // Only a report lost: the next one replaces it.
                LOGGER.debug("Could not write the progress of {} running task(s)", reports.size(), e);
            }
        }
        Thread.sleep(WRITE_INTERVAL);
    }

    /** Takes reports again after {@link #stop}, for an engine started again. */
    void restart() {
        writes.restart();
    }

    void stop(Duration patience) throws InterruptedException {
        writes.stop(patience);
    }

    /** Tells every node, once the transaction commits, that operators asked these running tasks to stop. */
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
