package io.github.khopland.pgtasks.flow;

/**
 * Starts, signals and cancels runs in a particular transaction, like a
 * {@link io.github.khopland.pgtasks.TaskWriter}: {@link Flows} itself joins the caller's,
 * {@link Flows#on} a JDBC connection's, and {@link Flows#independently()} its own.
 */
public interface FlowWriter {

    /**
     * Starts a run of the workflow with this key, in this writer's transaction: the run exists if
     * and only if that commits. Starting a key that has a run returns that run's handle, finished
     * or not, and starts nothing.
     *
     * @throws IllegalArgumentException if the workflow isn't registered on this node
     */
    <I, O> RunHandle<O> start(WorkflowRef<I, O> workflow, String key, I input);

    /**
     * Sends the run of the workflow with this key a signal, kept for its {@link Flow#await} of the
     * signal's name and waking the run, in this writer's transaction. Awaits consume signals oldest
     * first, so a signal sent before the run awaits it, or before the run's first activation, waits
     * for it. A signal to a run that doesn't exist or has finished is dropped.
     *
     * @throws IllegalArgumentException if the workflow isn't registered on this node
     */
    <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload);

    /**
     * Like {@link #signal(WorkflowRef, String, SignalRef, Object)}, kept once per run and dedup key:
     * a second signal with the key, such as a webhook delivered again, is dropped.
     */
    <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload, String dedupKey);

    /**
     * Asks the run of the workflow with this key to stop, in this writer's transaction, and wakes
     * it: the first {@link Flow} call that would do new work throws {@link CancelledException}, and
     * the run ends {@link RunStatus#CANCELLED}. A step already running finishes first. A run that
     * is {@link RunStatus#STUCK} is cancelled without its code running. Cancelling a run that
     * doesn't exist or has finished does nothing; the first reason given is kept.
     *
     * @throws IllegalArgumentException if the workflow isn't registered on this node
     */
    void cancel(WorkflowRef<?, ?> workflow, String key, String reason);
}
