package io.github.khopland.pgtasks.engine;

import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;

/**
 * One claimed task while its batch runs on this node: what its handler and an operator tell each
 * other meanwhile. An operator's request to stop counts until the task's decision is in
 * ({@link #end}); one that comes later is too late for this run, and stays with the task in the
 * store for the next claim, if the task doesn't finish now.
 */
final class RunningTask {

    /** Kept on a task cancelled while it ran. */
    static final String CANCELLED = "Cancelled by an operator while it ran";

    private final int topicId;
    private final long taskId;
    private final int claim;
    private final BatchDeadline deadline;
    private final Runnable reported;

    /** Guarded by this. */
    private boolean cancelRequested;
    /** Guarded by this: the decision is in, so a request to stop is too late. */
    private boolean ended;
    /** Guarded by this: the thread deciding this task alone, which a request to stop interrupts. */
    private @Nullable Thread thread;
    /** Guarded by this: the latest report not yet written, if any. */
    private TaskStore.@Nullable ProgressReport pending;

    /**
     * @param reported told when the handler reports progress, so it is written soon
     */
    RunningTask(int topicId, long taskId, int claim, BatchDeadline deadline, Runnable reported) {
        this.topicId = topicId;
        this.taskId = taskId;
        this.claim = claim;
        this.deadline = deadline;
        this.reported = reported;
    }

    int topicId() {
        return topicId;
    }

    long taskId() {
        return taskId;
    }

    int claim() {
        return claim;
    }

    BatchDeadline deadline() {
        return deadline;
    }

    /**
     * An operator asked the task to stop: interrupts the thread deciding it, if one is. Returns
     * whether the request counts, the decision not being in yet.
     */
    synchronized boolean requestCancel() {
        if (ended) {
            return false;
        }
        if (!cancelRequested) {
            cancelRequested = true;
            if (thread != null) {
                thread.interrupt();
            }
        }
        return true;
    }

    synchronized boolean cancelRequested() {
        return cancelRequested;
    }

    /** The thread that decides this task alone starts: interrupted at once if the task was asked to stop already. */
    synchronized void deciding(Thread current) {
        if (ended) {
            return;
        }
        thread = current;
        if (cancelRequested) {
            current.interrupt();
        }
    }

    /**
     * The decision is in: no request to stop counts from now on, and nothing interrupts the
     * deciding thread any more. Returns whether the task was asked to stop before.
     */
    synchronized boolean end() {
        ended = true;
        thread = null;
        return cancelRequested;
    }

    /** Keeps the handler's latest report, for the next write. */
    void report(@Nullable Double fraction, @Nullable String message) {
        TaskStore.ProgressReport report = new TaskStore.ProgressReport(taskId, claim, fraction, TaskProgress.storable(message));
        synchronized (this) {
            pending = report;
        }
        reported.run();
    }

    /** The report to write, if there is one since the last write. */
    synchronized TaskStore.@Nullable ProgressReport takeReport() {
        TaskStore.ProgressReport report = pending;
        pending = null;
        return report;
    }
}
