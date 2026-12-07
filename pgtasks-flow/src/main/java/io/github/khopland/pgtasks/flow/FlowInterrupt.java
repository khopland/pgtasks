package io.github.khopland.pgtasks.flow;

import java.io.Serial;
import java.time.Instant;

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
        CRASH,
        /** The run waits: for a time, a signal, or a step's next attempt. Its journal says what for. */
        WAIT,
        /** A branch of {@code any(...)} that lost: another returned first. */
        DROPPED,
        /** The run continues as new ({@link Flow#continueAsNew}) with {@link #input()}. */
        CONTINUE,
        /** A replay ({@link FlowTester#replay}) came to the end of the journal: the code would do new work here. */
        REPLAYED
    }

    private final Reason reason;
    private final @Nullable String waitingFor;
    private final @Nullable Instant wakeAt;
    private final transient @Nullable Object input;

    FlowInterrupt(Reason reason, String message, @Nullable Throwable cause) {
        super(message, cause);
        this.reason = reason;
        this.waitingFor = null;
        this.wakeAt = null;
        this.input = null;
    }

    private FlowInterrupt(Object input) {
        super("Continuing as new", null, false, false);
        this.reason = Reason.CONTINUE;
        this.waitingFor = null;
        this.wakeAt = null;
        this.input = input;
    }

    /** The run starts over with this input. */
    static FlowInterrupt continuing(Object input) {
        return new FlowInterrupt(input);
    }

    /** The input the run continues with, for {@link Reason#CONTINUE}. */
    @Nullable Object input() {
        return input;
    }

    private FlowInterrupt(String waitingFor, @Nullable Instant wakeAt) {
        super("Waiting for " + waitingFor + (wakeAt == null ? "" : " until " + wakeAt), null, false, false);
        this.reason = Reason.WAIT;
        this.waitingFor = waitingFor;
        this.wakeAt = wakeAt;
        this.input = null;
    }

    /** The run waits for this, until this time if any: for nothing but a signal or a cancel if not. */
    static FlowInterrupt waiting(String waitingFor, @Nullable Instant wakeAt) {
        return new FlowInterrupt(waitingFor, wakeAt);
    }

    Reason reason() {
        return reason;
    }

    /** What the run waits for, for a wait. */
    @Nullable String waitingFor() {
        return waitingFor;
    }

    /** When the run wakes up, for a wait at a time. */
    @Nullable Instant wakeAt() {
        return wakeAt;
    }
}
