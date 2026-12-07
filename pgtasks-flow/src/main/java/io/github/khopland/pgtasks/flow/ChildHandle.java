package io.github.khopland.pgtasks.flow;

import org.jspecify.annotations.Nullable;

/**
 * A child run a workflow started with {@link Flow#startChild}: usable only in the parent's
 * workflow, on its thread, like the {@link Flow} itself.
 */
public interface ChildHandle<O> {

    /** The child's workflow. */
    WorkflowRef<?, O> workflow();

    /** The child's key. */
    String key();

    /**
     * Waits for the child to finish, without holding a thread, and returns its output: journaled,
     * so the same on replay.
     *
     * @throws ChildFailedException if it ended without completing
     */
    @Nullable O result();
}
