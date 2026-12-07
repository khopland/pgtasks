package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.jspecify.annotations.Nullable;

/**
 * A run by its workflow and key: to see where it is and await its output, from any node. The run
 * is visible once the transaction that started it has committed.
 */
public final class RunHandle<O> {

    private final FlowRunner runner;
    private final WorkflowRef<?, O> workflow;
    private final String key;

    RunHandle(FlowRunner runner, WorkflowRef<?, O> workflow, String key) {
        this.runner = runner;
        this.workflow = workflow;
        this.key = key;
    }

    /** The run's workflow. */
    public WorkflowRef<?, O> workflow() {
        return workflow;
    }

    /** The run's key. */
    public String key() {
        return key;
    }

    /** The run as stored now; empty until its start has committed. */
    public Optional<RunView> view() {
        return runner.find(workflow.name(), key);
    }

    /**
     * Where the run is now.
     *
     * @throws IllegalStateException if there's no such run: its start hasn't committed, or rolled back
     */
    public RunStatus status() {
        return view().orElseThrow(() -> new IllegalStateException("No run " + workflow + "/" + key + ": its start hasn't committed")).status();
    }

    /**
     * Waits for the run to finish and returns its output. Told by the store's notifications when
     * it finishes, on whichever node, and looks again on every heartbeat in case one was lost.
     *
     * @throws RunFailedException if it failed, was cancelled or terminated
     * @throws TimeoutException   if it didn't finish in time
     */
    public @Nullable O await(Duration timeout) throws RunFailedException, TimeoutException, InterruptedException {
        RunView finished;
        CompletableFuture<RunView> waiting = runner.finished(workflow.name(), key);
        try {
            finished = waiting.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Awaiting run " + workflow + "/" + key + " failed", e.getCause());
        } catch (TimeoutException e) {
            waiting.cancel(false);
            throw new TimeoutException("Run " + workflow + "/" + key + " didn't finish within " + timeout);
        }
        return output(finished);
    }

    /** The run's output once it finishes; fails with {@link RunFailedException} if it doesn't complete. */
    public CompletableFuture<@Nullable O> result() {
        return runner.finished(workflow.name(), key).thenApply(run -> {
            try {
                return output(run);
            } catch (RunFailedException e) {
                throw new java.util.concurrent.CompletionException(e);
            }
        });
    }

    private @Nullable O output(RunView run) throws RunFailedException {
        if (run.status() != RunStatus.COMPLETED) {
            throw new RunFailedException(run);
        }
        String output = run.output();
        return output == null ? null : runner.context().codec(workflow.output()).decode(output);
    }

    /**
     * The value the run last published under this key ({@link Flow#publish}), decoded as this type;
     * empty if it published none, or there's no such run.
     */
    public <T> Optional<T> query(String key, Class<T> type) {
        java.util.Objects.requireNonNull(key, "key");
        java.util.Objects.requireNonNull(type, "type");
        return runner.context().transact("Querying run " + this, transaction -> {
            Optional<RunView> run = runner.store().find(transaction, workflow.name(), this.key);
            return run.isEmpty() ? Optional.<FlowStore.Value>empty() : runner.store().state(transaction, run.get().runId(), key);
        }).map(value -> runner.context().codec(type).decode(value.text()));
    }

    @Override
    public String toString() {
        return "run " + workflow + "/" + key;
    }
}
