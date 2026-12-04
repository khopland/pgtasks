package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;

/**
 * A sliding-window counter made from the previous and current fixed windows: as the current
 * window advances, the previous one counts for less. Kept as plain values, so {@link SharedWindows}
 * can read, update and write it back in one transaction.
 */
final class SlidingCounter implements WindowCounter {

    private long windowStart;
    private long previous;
    private long current;
    private boolean changed;

    /** A counter that starts empty in the window containing the first admission. */
    public SlidingCounter() {
    }

    /** A counter loaded from shared storage. */
    public SlidingCounter(long windowStart, long previous, long current) {
        this.windowStart = windowStart;
        this.previous = previous;
        this.current = current;
    }

    @Override
    public ClusterRateLimit.Mode mode() {
        return ClusterRateLimit.Mode.SLIDING;
    }

    public long windowStart() {
        return windowStart;
    }

    public long previous() {
        return previous;
    }

    public long current() {
        return current;
    }

    /** Whether anything changed since it was loaded, so a store can skip saving it. */
    @Override
    public boolean changed() {
        return changed;
    }

    /**
     * Reserves up to {@code wanted} of what the window allows at {@code now} (epoch milliseconds),
     * with {@code limit} claims allowed per window. The reservation is optimistic: a gate that ends
     * up claiming fewer tasks returns them with {@link #settle}.
     */
    @Override
    public Admission admit(long now, long windowMillis, long limit, int wanted) {
        if (windowMillis < 1 || limit < 1 || wanted < 1) {
            throw new IllegalArgumentException("A window, limit and wanted count must be positive");
        }
        roll(now, windowMillis);
        long available = (long) Math.floor(limit - weight(now, windowMillis) + 1e-9);
        if (available >= 1) {
            long reserved = Math.min(available, wanted);
            current += reserved;
            changed = true;
            return new Admission(reserved, Duration.ZERO, windowStart, windowMillis, ClusterRateLimit.Mode.SLIDING);
        }
        return new Admission(0, Duration.ofMillis(waitMillis(now, windowMillis, limit)), windowStart, windowMillis, ClusterRateLimit.Mode.SLIDING);
    }

    /**
     * Settles a reservation with the number of tasks the claim actually got, at {@code now}. What
     * went unused comes off the window it was counted in: the current one, the previous one once
     * the window has moved on, or nowhere once that window no longer counts.
     */
    @Override
    public void settle(Admission admission, int tasks, long now) {
        if (admission.mode() != ClusterRateLimit.Mode.SLIDING) {
            return;
        }
        long unused = admission.reserved() - Math.max(0, tasks);
        if (unused <= 0) {
            return;
        }
        long windowMillis = admission.windowMillis();
        roll(now, windowMillis);
        if (admission.anchor() == windowStart) {
            current = Math.max(0, current - unused);
            changed = true;
        } else if (admission.anchor() == windowStart - windowMillis) {
            previous = Math.max(0, previous - unused);
            changed = true;
        }
    }

    @Override
    public long used(long now, long windowMillis) {
        long start = Math.floorDiv(now, windowMillis) * windowMillis;
        long effectiveStart;
        long effectivePrevious;
        long effectiveCurrent;
        if (start <= windowStart) {
            effectiveStart = windowStart;
            effectivePrevious = previous;
            effectiveCurrent = current;
        } else if (start == windowStart + windowMillis) {
            effectiveStart = start;
            effectivePrevious = current;
            effectiveCurrent = 0;
        } else {
            return 0;
        }
        double fraction = Math.min(1.0, Math.max(0.0, (double) (now - effectiveStart) / windowMillis));
        double weighted = effectivePrevious * (1 - fraction) + effectiveCurrent;
        return Math.max(0L, (long) Math.ceil(weighted - 1e-9));
    }

    /** The window's start and its previous and current counts: {@code 1700000000000 12 30}. */
    @Override
    public String encode() {
        return windowStart + " " + previous + " " + current;
    }

    static SlidingCounter decode(String value) {
        String[] parts = value.trim().split(" ", -1);
        if (parts.length != 3) {
            throw new IllegalStateException("A cluster rate limit counter is stored as something else: " + value);
        }
        try {
            return new SlidingCounter(Long.parseLong(parts[0]), Long.parseLong(parts[1]), Long.parseLong(parts[2]));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("A cluster rate limit counter is stored as something else: " + value, e);
        }
    }

    /** Moves the previous/current pair onto the window containing {@code now}. */
    private void roll(long now, long windowMillis) {
        long start = Math.floorDiv(now, windowMillis) * windowMillis;
        if (start <= windowStart) {
            // Still in the stored window (or, after a longer window was configured, before it).
            return;
        }
        // The next window keeps the old count as its previous one; further on, or after the
        // window's length changed, nothing earlier still counts.
        previous = start == windowStart + windowMillis ? current : 0;
        current = 0;
        windowStart = start;
        changed = true;
    }

    /** The previous window's remaining share, plus all of the current one. */
    private double weight(long now, long windowMillis) {
        double fraction = Math.min(1.0, Math.max(0.0, (double) (now - windowStart) / windowMillis));
        return previous * (1 - fraction) + current;
    }

    /** How long until one slot is free, from the previous window's decay or the next boundary. */
    private long waitMillis(long now, long windowMillis, long limit) {
        long untilBoundary = Math.max(1, windowMillis - (now - windowStart));
        if (previous > 0 && current < limit) {
            double deficit = 1 + weight(now, windowMillis) - limit;
            long wait = (long) Math.ceil(deficit / ((double) previous / windowMillis));
            return Math.max(1, Math.min(wait, untilBoundary));
        }
        return untilBoundary;
    }
}
