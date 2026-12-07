package io.github.khopland.pgtasks.flow;

import java.util.Locale;

/** Where a run is. */
public enum RunStatus {
    /** Started, and not activated yet. */
    PENDING,
    /** An activation runs it, or ran it and stopped without finishing, as on a crash. */
    RUNNING,
    /** Waiting for a timer, a signal or a child; no thread or claim is held. */
    WAITING,
    /** Running its compensations after a failure or a cancel. */
    COMPENSATING,
    /** Returned its output. Final. */
    COMPLETED,
    /** Threw. Final. */
    FAILED,
    /** Cancelled, and its compensations ran. Final. */
    CANCELLED,
    /** Ended by an operator, without compensation. Final. */
    TERMINATED,
    /**
     * Its code no longer matches its journal ({@link NonDeterminismException}): it waits, its
     * driver task dead-lettered, until the code is fixed and the task revived.
     */
    STUCK,
    /** A compensation failed after its retries: an operator retries, skips or terminates it. */
    COMPENSATION_FAILED;

    /** Whether the run has finished for good. */
    public boolean finished() {
        return this == COMPLETED || this == FAILED || this == CANCELLED || this == TERMINATED;
    }

    /** As stored: lowercase. */
    String stored() {
        return name().toLowerCase(Locale.ROOT);
    }

    static RunStatus ofStored(String stored) {
        return valueOf(stored.toUpperCase(Locale.ROOT));
    }
}
