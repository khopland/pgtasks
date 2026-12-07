package io.github.khopland.pgtasks.flow;

import java.io.Serial;

/**
 * Thrown into a workflow by the first {@link Flow} call that would do new work after its run was
 * cancelled ({@link Flows#cancel}) or passed its deadline: the run ends {@link RunStatus#CANCELLED}
 * however the workflow goes on, since every later call throws it again. Calls the journal already
 * has still return what they did, so the code gets to where it stopped.
 */
public final class CancelledException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String reason;

    CancelledException(String reason) {
        super("The run was cancelled: " + reason);
        this.reason = reason;
    }

    /** Why the run was cancelled. */
    public String reason() {
        return reason;
    }
}
