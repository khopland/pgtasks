package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * When a batch's handler is cancelled: the topic's {@code batchDeadline} from the start, moved
 * later by {@link io.github.khopland.pgtasks.Work#extendDeadline}. Kept on the JVM's monotonic
 * clock, so a stepped wall clock doesn't move it; shown as an instant of the store's clock.
 * Once {@linkplain #pass passed}, it never moves again: the handler is being cancelled.
 */
final class BatchDeadline {

    /** The most a handler can extend by in one call: a year, far past any batch that still makes sense. */
    static final Duration MAX_EXTENSION = Duration.ofDays(365);

    private final Duration initial;
    private final InstantSource clock;
    private final LongSupplier nanoTime;
    /** Guarded by this: the deadline, by {@link #nanoTime}. */
    private long at;
    /** Guarded by this. */
    private boolean extended;
    /** Guarded by this. */
    private boolean passed;

    BatchDeadline(Duration initial, InstantSource clock) {
        this(initial, clock, System::nanoTime);
    }

    BatchDeadline(Duration initial, InstantSource clock, LongSupplier nanoTime) {
        this.initial = Objects.requireNonNull(initial, "initial");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.nanoTime = nanoTime;
        this.at = nanoTime.getAsLong() + initial.toNanos();
    }

    /** How long until the deadline, zero or less once it is due. */
    synchronized long remainingNanos() {
        return at - nanoTime.getAsLong();
    }

    /** The deadline as an instant of the store's clock. */
    synchronized Instant instant() {
        return clock.instant().plusNanos(at - nanoTime.getAsLong());
    }

    /**
     * Moves the deadline to at least {@code atLeast} from now; never earlier, and not at all once it
     * has passed. Returns the deadline afterwards.
     */
    synchronized Instant extend(Duration atLeast) {
        Objects.requireNonNull(atLeast, "atLeast");
        if (atLeast.isNegative() || atLeast.compareTo(MAX_EXTENSION) > 0) {
            throw new IllegalArgumentException("A deadline is extended by zero to " + MAX_EXTENSION.toDays() + " days, not " + atLeast);
        }
        long now = nanoTime.getAsLong();
        long wanted = now + atLeast.toNanos();
        if (!passed && wanted - at > 0) {
            at = wanted;
            extended = true;
        }
        return clock.instant().plusNanos(at - now);
    }

    /** Whether a handler moved it. */
    synchronized boolean extended() {
        return extended;
    }

    /** Marks the deadline passed if it is due, so it can't be extended any more; false if it was extended meanwhile. */
    synchronized boolean pass() {
        if (at - nanoTime.getAsLong() > 0) {
            return false;
        }
        passed = true;
        return true;
    }

    /** What a task that ran past it fails with. */
    synchronized String exceeded() {
        return "Batch deadline of " + initial + (extended ? ", extended to " + instant() + "," : "") + " exceeded";
    }
}
