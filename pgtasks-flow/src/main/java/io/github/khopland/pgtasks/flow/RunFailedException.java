package io.github.khopland.pgtasks.flow;

import java.io.Serial;

/** The run awaited didn't complete: it failed, was cancelled or terminated. */
public final class RunFailedException extends Exception {

    @Serial
    private static final long serialVersionUID = 1L;

    private final transient RunView run;

    RunFailedException(RunView run) {
        super("Run " + run.runId() + " (" + run.workflow() + "/" + run.runKey() + ") is " + run.status().stored()
            + (run.error() == null ? "" : ": " + firstLine(run.error())));
        this.run = run;
    }

    private static String firstLine(String error) {
        int end = error.indexOf('\n');
        return end < 0 ? error : error.substring(0, end);
    }

    /** The run as it finished. */
    public RunView run() {
        return run;
    }
}
