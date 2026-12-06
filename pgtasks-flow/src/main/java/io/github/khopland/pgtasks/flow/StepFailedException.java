package io.github.khopland.pgtasks.flow;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

/**
 * A step failed after its last attempt: thrown into the workflow where it called the step, the
 * same on every replay. Catch it to go on another way; let it out to fail the run. The original
 * exception is its cause the first time only: on replay, only its class name and message are known.
 */
public final class StepFailedException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    private final String step;
    private final String errorType;
    private final int attempts;

    StepFailedException(String step, String errorType, @Nullable String message, int attempts, @Nullable Throwable cause) {
        super("Step '" + step + "' failed after " + attempts + (attempts == 1 ? " attempt: " : " attempts: ") + errorType
            + (message == null ? "" : ": " + message), cause);
        this.step = step;
        this.errorType = errorType;
        this.attempts = attempts;
    }

    /** The step's name. */
    public String step() {
        return step;
    }

    /** The class name of what the step threw. */
    public String errorType() {
        return errorType;
    }

    /** How many times the step ran. */
    public int attempts() {
        return attempts;
    }
}
