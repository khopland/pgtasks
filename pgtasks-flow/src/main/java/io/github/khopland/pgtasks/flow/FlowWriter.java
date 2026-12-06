package io.github.khopland.pgtasks.flow;

/**
 * Starts runs in a particular transaction, like a {@link io.github.khopland.pgtasks.TaskWriter}:
 * {@link Flows} itself joins the caller's, {@link Flows#on} a JDBC connection's, and
 * {@link Flows#independently()} its own.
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
}
