package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;

/**
 * A cluster rate limit counter for one topic, kept in extension data by {@link SharedWindows}.
 * Implemented by {@link SlidingCounter} (approximate sliding window) and {@link StrictWindowCounter}
 * (exact rolling window).
 */
interface WindowCounter {

    /**
     * How many claims this gate may make now, or how long it should wait. Remembers the window
     * start or admission timestamp and mode it was counted in, so what goes unused is returned to
     * the same counter.
     */
    record Admission(long reserved, Duration delay, long anchor, long windowMillis, ClusterRateLimit.Mode mode) {

        /** Whether nothing was reserved and the gate waits {@link #delay()}. */
        boolean waits() {
            return reserved == 0;
        }
    }

    /** Which windowing algorithm this counter implements. */
    ClusterRateLimit.Mode mode();

    /** Whether anything changed since it was loaded, so a store can skip saving it. */
    boolean changed();

    /**
     * Reserves up to {@code wanted} of what the window allows at {@code now} (epoch milliseconds),
     * with {@code limit} claims allowed per window.
     */
    Admission admit(long now, long windowMillis, long limit, int wanted);

    /** Settles a reservation with the number of tasks the claim actually got, at {@code now}. */
    void settle(Admission admission, int tasks, long now);

    /** Current count within the window at {@code now}, without modifying the counter. */
    long used(long now, long windowMillis);

    /** Encodes this counter for storage in extension data. */
    String encode();
}
