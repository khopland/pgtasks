package io.github.khopland.pgtasks.flow;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

/**
 * Thrown into a parent workflow by {@link ChildHandle#result()} when its child run ended without
 * completing: failed, cancelled or terminated, or its compensation failed. Thrown the same on replay.
 */
public final class ChildFailedException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String workflow;
    private final String key;
    private final RunStatus status;

    ChildFailedException(String workflow, String key, RunStatus status, @Nullable String error) {
        super("Child run " + workflow + "/" + key + " ended " + status + (error == null || error.isEmpty() ? "" : ": " + error));
        this.workflow = workflow;
        this.key = key;
        this.status = status;
    }

    /** The child's workflow. */
    public String workflow() {
        return workflow;
    }

    /** The child's key. */
    public String key() {
        return key;
    }

    /** How the child ended. */
    public RunStatus status() {
        return status;
    }
}
