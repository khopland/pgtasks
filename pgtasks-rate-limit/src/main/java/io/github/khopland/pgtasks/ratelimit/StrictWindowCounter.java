package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;
import java.util.Arrays;

/**
 * An exact rolling-window counter keeping sorted {@code (epochMillis, count)} batch admissions.
 * Guarantees that across all nodes, total admitted claims in any rolling window of length
 * {@code windowMillis} never exceed {@code limit}.
 *
 * <p>When distinct timestamp entries exceed {@link #maxEntries}, the oldest adjacent entries are
 * merged into the newer timestamp of the pair. Moving counts forward in time is a conservative
 * ceiling: it never undercounts active admissions, so the rolling-window cap holds while keeping
 * the stored value compact.
 */
final class StrictWindowCounter implements WindowCounter {

    /** Format prefix in extension data so strict and sliding counters can be told apart cleanly. */
    static final String PREFIX = "strict";

    /** Generous cap on distinct timestamp entries kept in extension data. */
    static final int DEFAULT_MAX_ENTRIES = 512;

    private final int maxEntries;
    private long[] timestamps;
    private long[] counts;
    private int size;
    private boolean changed;

    /** An empty counter with the default entry cap. */
    StrictWindowCounter() {
        this(DEFAULT_MAX_ENTRIES);
    }

    /** An empty counter with a custom entry cap, for tests. */
    StrictWindowCounter(int maxEntries) {
        if (maxEntries < 2) {
            throw new IllegalArgumentException("maxEntries must be at least 2, not " + maxEntries);
        }
        this.maxEntries = maxEntries;
        this.timestamps = new long[8];
        this.counts = new long[8];
    }

    @Override
    public ClusterRateLimit.Mode mode() {
        return ClusterRateLimit.Mode.STRICT;
    }

    @Override
    public boolean changed() {
        return changed;
    }

    /** Number of distinct timestamp entries currently retained. */
    int entries() {
        return size;
    }

    @Override
    public Admission admit(long now, long windowMillis, long limit, int wanted) {
        if (windowMillis < 1 || limit < 1 || wanted < 1) {
            throw new IllegalArgumentException("A window, limit and wanted count must be positive");
        }
        prune(now, windowMillis);
        long used = totalCount();
        if (used < limit) {
            long reserved = Math.min(limit - used, wanted);
            record(now, reserved);
            compact();
            changed = true;
            return new Admission(reserved, Duration.ZERO, now, windowMillis, ClusterRateLimit.Mode.STRICT);
        }
        long oldest = timestamps[0];
        long waitMillis = Math.max(1L, windowMillis - (now - oldest));
        return new Admission(0, Duration.ofMillis(waitMillis), now, windowMillis, ClusterRateLimit.Mode.STRICT);
    }

    @Override
    public void settle(Admission admission, int tasks, long now) {
        if (admission.mode() != ClusterRateLimit.Mode.STRICT) {
            return;
        }
        long unused = admission.reserved() - Math.max(0, tasks);
        if (unused <= 0) {
            return;
        }
        prune(now, admission.windowMillis());
        int pos = Arrays.binarySearch(timestamps, 0, size, admission.anchor());
        if (pos < 0) {
            return;
        }
        long remaining = counts[pos] - unused;
        if (remaining > 0) {
            counts[pos] = remaining;
        } else {
            int tail = size - pos - 1;
            if (tail > 0) {
                System.arraycopy(timestamps, pos + 1, timestamps, pos, tail);
                System.arraycopy(counts, pos + 1, counts, pos, tail);
            }
            size--;
        }
        changed = true;
    }

    @Override
    public long used(long now, long windowMillis) {
        long sum = 0;
        for (int i = 0; i < size; i++) {
            if (!expired(timestamps[i], now, windowMillis)) {
                sum += counts[i];
            }
        }
        return sum;
    }

    @Override
    public String encode() {
        if (size == 0) {
            return PREFIX;
        }
        StringBuilder out = new StringBuilder(PREFIX.length() + 1 + size * 18);
        out.append(PREFIX).append(' ');
        for (int i = 0; i < size; i++) {
            if (i > 0) {
                out.append(',');
            }
            out.append(timestamps[i]).append(':').append(counts[i]);
        }
        return out.toString();
    }

    /** Whether {@code value} is encoded in the strict format. */
    static boolean isEncoded(String value) {
        String trimmed = value.trim();
        return trimmed.equals(PREFIX) || trimmed.startsWith(PREFIX + " ");
    }

    static StrictWindowCounter decode(String value) {
        return decode(value, DEFAULT_MAX_ENTRIES);
    }

    static StrictWindowCounter decode(String value, int maxEntries) {
        String trimmed = value.trim();
        if (trimmed.equals(PREFIX)) {
            return new StrictWindowCounter(maxEntries);
        }
        if (!trimmed.startsWith(PREFIX + " ")) {
            throw new IllegalStateException("A cluster rate limit counter is stored as something else: " + value);
        }
        String body = trimmed.substring(PREFIX.length() + 1).trim();
        if (body.isEmpty()) {
            return new StrictWindowCounter(maxEntries);
        }
        String[] parts = body.split(",", -1);
        StrictWindowCounter counter = new StrictWindowCounter(maxEntries);
        for (String part : parts) {
            int colon = part.indexOf(':');
            if (colon < 1 || colon == part.length() - 1) {
                throw new IllegalStateException("A cluster rate limit counter is stored as something else: " + value);
            }
            long ts;
            long count;
            try {
                ts = Long.parseLong(part.substring(0, colon));
                count = Long.parseLong(part.substring(colon + 1));
            } catch (NumberFormatException e) {
                throw new IllegalStateException("A cluster rate limit counter is stored as something else: " + value, e);
            }
            if (count < 1) {
                throw new IllegalStateException("A cluster rate limit counter is stored as something else: " + value);
            }
            counter.record(ts, count);
        }
        return counter;
    }

    private void prune(long now, long windowMillis) {
        int keep = 0;
        while (keep < size && expired(timestamps[keep], now, windowMillis)) {
            keep++;
        }
        if (keep > 0) {
            int remaining = size - keep;
            if (remaining > 0) {
                System.arraycopy(timestamps, keep, timestamps, 0, remaining);
                System.arraycopy(counts, keep, counts, 0, remaining);
            }
            size = remaining;
            changed = true;
        }
    }

    private void record(long timestamp, long count) {
        if (size == 0 || timestamp > timestamps[size - 1]) {
            ensureCapacity(size + 1);
            timestamps[size] = timestamp;
            counts[size] = count;
            size++;
            return;
        }
        if (timestamp == timestamps[size - 1]) {
            counts[size - 1] += count;
            return;
        }
        int pos = Arrays.binarySearch(timestamps, 0, size, timestamp);
        if (pos >= 0) {
            counts[pos] += count;
            return;
        }
        int insert = -(pos + 1);
        ensureCapacity(size + 1);
        System.arraycopy(timestamps, insert, timestamps, insert + 1, size - insert);
        System.arraycopy(counts, insert, counts, insert + 1, size - insert);
        timestamps[insert] = timestamp;
        counts[insert] = count;
        size++;
    }

    /** Merges the oldest entries into the newer timestamp of the pair so size stays within {@link #maxEntries}. */
    private void compact() {
        if (size <= maxEntries) {
            return;
        }
        int excess = size - maxEntries;
        long merged = 0;
        for (int i = 0; i <= excess; i++) {
            merged += counts[i];
        }
        counts[excess] = merged;
        System.arraycopy(timestamps, excess, timestamps, 0, maxEntries);
        System.arraycopy(counts, excess, counts, 0, maxEntries);
        size = maxEntries;
    }

    private long totalCount() {
        long sum = 0;
        for (int i = 0; i < size; i++) {
            sum += counts[i];
        }
        return sum;
    }

    private void ensureCapacity(int needed) {
        if (needed <= timestamps.length) {
            return;
        }
        int capacity = Math.max(needed, timestamps.length * 2);
        timestamps = Arrays.copyOf(timestamps, capacity);
        counts = Arrays.copyOf(counts, capacity);
    }

    private static boolean expired(long timestamp, long now, long windowMillis) {
        return now >= timestamp && now - timestamp >= windowMillis;
    }
}
