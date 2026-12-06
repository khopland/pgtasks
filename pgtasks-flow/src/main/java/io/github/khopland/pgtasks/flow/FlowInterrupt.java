package io.github.khopland.pgtasks.flow;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

/**
 * Ends an activation from inside a {@link Flow} call: an {@link Error}, so a workflow's
 * {@code catch (Exception e)} doesn't swallow it. The activation remembers it, so one that is
 * swallowed anyway (by {@code catch (Throwable t)}) still ends the activation at the next call or
 * when the workflow returns. Never leaves the driver's handler.
 */
final class FlowInterrupt extends Error {

    @Serial
    private static final long serialVersionUID = 1L;

    /** Why the activation ends. */
    enum Reason {
        /** A later activation of the run started elsewhere: this one may write nothing more. */
        FENCED,
        /** A checkpoint failed, such as when the database can't be reached: the activation is tried again. */
        INFRASTRUCTURE,
        /** A test asked for a crash after a checkpoint ({@link FlowTester#crashAfterEachStep}). */
        CRASH
    }

    private final Reason reason;

    FlowInterrupt(Reason reason, String message, @Nullable Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    Reason reason() {
        return reason;
    }
}
