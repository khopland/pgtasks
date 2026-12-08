package io.github.khopland.pgtasks.engine;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The scope of one batch. Work forked into it runs on virtual threads and cannot outlive the
 * batch: closing the scope cancels and joins whatever is left. Stands in for
 * StructuredTaskScope, which is still a preview API in JDK 25; never exposed publicly.
 */
final class BatchScope implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(BatchScope.class);

    private final String name;
    private final ExecutorService executor;
    private final BooleanSupplier stopping;
    private final Runnable ignoringCancellation;
    private volatile boolean abandoned;
    private volatile @Nullable Future<?> work;
    /** Set before the work is interrupted for the whole batch: by the deadline, a stop or a fence. */
    private volatile boolean cancelled;

    /**
     * @param stopping             whether the engine is stopping, when the scope stops waiting for work that ignores cancellation
     * @param ignoringCancellation told once if work goes on a second after it was cancelled, while the scope waits for it
     * @param threads              makes the scope's threads
     */
    BatchScope(String name, BooleanSupplier stopping, Runnable ignoringCancellation, Thread.Builder threads) {
        this.name = name;
        this.stopping = stopping;
        this.ignoringCancellation = ignoringCancellation;
        this.executor = Executors.newThreadPerTaskExecutor(threads.name(name + "-", 0).factory());
    }

    /**
     * Whether the work was cancelled for the whole batch, set before it is interrupted: an
     * interrupt the work sees then is the batch's, not one meant for a single task.
     */
    boolean cancelled() {
        return cancelled;
    }

    /** Whether work in the scope ignored cancellation and still runs: its claims must not be handed back. */
    boolean abandoned() {
        return abandoned;
    }

    /**
     * Runs the work in the scope and waits at most until the deadline, which the work may extend
     * meanwhile, running {@code atDeadline} before cancelling it.
     */
    <V> V call(Callable<V> work, BatchDeadline deadline, Runnable atDeadline) throws Exception {
        Future<V> future = executor.submit(work);
        this.work = future;
        try {
            while (true) {
                try {
                    return future.get(Math.max(0, deadline.remainingNanos()), TimeUnit.NANOSECONDS);
                } catch (TimeoutException e) {
                    if (!deadline.pass()) {
                        // Extended meanwhile: wait on.
                        continue;
                    }
                    cancelled = true;
                    try {
                        atDeadline.run();
                    } finally {
                        future.cancel(true);
                    }
                    throw e;
                }
            }
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw e;
        } catch (InterruptedException e) {
            cancelled = true;
            future.cancel(true);
            throw e;
        }
    }

    /**
     * Cancels the work from another thread: {@link #call} then throws a
     * {@link java.util.concurrent.CancellationException} at once, and {@link #close} waits for
     * the work to end, as after a deadline.
     */
    void cancel() {
        cancelled = true;
        Future<?> current = work;
        if (current != null) {
            current.cancel(true);
        }
        executor.shutdownNow();
    }

    /**
     * Cancels what is left and waits until it has ended, however long that takes: work that
     * ignores cancellation keeps its tasks claimed, so a retry can't run next to it. Only an
     * engine that is stopping gives up waiting; the claims then stay until the node expires.
     */
    @Override
    public void close() {
        cancelled = true;
        executor.shutdownNow();
        try {
            if (executor.awaitTermination(1, TimeUnit.SECONDS)) {
                return;
            }
            LOGGER.warn("Work in {} ignored cancellation and is still running; its tasks stay claimed until it ends", name);
            try {
                ignoringCancellation.run();
            } catch (RuntimeException e) {
                LOGGER.warn("Could not record that work in {} ignored cancellation", name, e);
            }
            long waited = 1;
            while (!executor.awaitTermination(1, TimeUnit.SECONDS)) {
                waited++;
                if (stopping.getAsBoolean()) {
                    abandoned = true;
                    LOGGER.warn("Gave up waiting for {} as the engine stops; its tasks stay claimed until this node expires", name);
                    return;
                }
                if (waited % 60 == 0) {
                    LOGGER.warn("Work in {} still runs {} s after it was cancelled", name, waited);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            abandoned = !executor.isTerminated();
        }
    }
}
