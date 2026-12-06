package io.github.khopland.pgtasks.engine;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLongArray;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Random, seeded pauses at the points where the engine's threads race, for finding tests that pass
 * only because one thread usually wins: a handler's effect seen before its batch commits, a claim
 * that usually comes before another node's, a wake-up that usually arrives in time. Off unless the
 * {@value #PROPERTY} system property is set, to a seed or to {@code random}.
 *
 * <p>A seed turns on some of the points, each with even odds, and one call in four at a point that
 * is on pauses for 0 to {@value #MAX_PROPERTY} ms (default {@value #DEFAULT_MAX_MILLIS}): often
 * enough to hold a thread back now and then, not so often that a test running hundreds of tasks in
 * a row outlasts its timeouts. Pausing
 * everywhere at once mostly cancels out: a long pause before a commit finds the thread that should
 * overtake it paused as well. With only some points on, a run that holds one thread back and lets
 * the other go comes up every few seeds.
 *
 * <p>The n-th pause at a point is the same for a seed, so a seed that fails a test often fails it
 * again, though the threads still race and it may take a few runs. The calls are counted per JVM:
 * run the seed again on the same tests as the run that failed, not on the one test alone. {@code scripts/flaky-hunt.sh}
 * runs tests over and over with a new seed each time.
 */
final class Jitter {

    static final String PROPERTY = "pgtasks.test.jitter";
    static final String MAX_PROPERTY = "pgtasks.test.jitter.max-ms";
    static final int DEFAULT_MAX_MILLIS = 100;

    private static final Logger LOGGER = LoggerFactory.getLogger(Jitter.class);
    private static final @Nullable Jitter ON = fromProperties();

    /** Where the engine pauses. */
    enum Point {
        /** A worker about to claim: another node, or another topic, gets there first. */
        CLAIM(0),
        /** A batch claimed and about to run its handler. */
        RUN(1),
        /**
         * A batch's handler done, its completion not yet begun: what the handler did is seen, and
         * none of it is stored. The in-memory store runs one transaction at a time, so there this is
         * the window, not {@link #COMMIT}.
         */
        HANDLED(2),
        /** A batch's completion written, its hooks run, and its transaction about to commit. */
        COMMIT(3),
        /** A batch's completion committed, before its listeners, observers and resources hear of it. */
        COMMITTED(4),
        /** About to send the wake-up notification for pushes that committed. */
        NOTIFY(5);

        /** Its place among the points: its call count's, and part of its pauses' seed. */
        final int index;

        Point(int index) {
            this.index = index;
        }
    }

    private final long seed;
    private final int maxMillis;
    private final boolean[] on = new boolean[Point.values().length];
    /** The calls so far at each point, by its index. */
    private final AtomicLongArray calls = new AtomicLongArray(Point.values().length);

    Jitter(long seed, int maxMillis) {
        if (maxMillis < 1) {
            throw new IllegalArgumentException(MAX_PROPERTY + " must be at least 1, not " + maxMillis);
        }
        this.seed = seed;
        this.maxMillis = maxMillis;
        long choice = mix(seed);
        for (Point point : Point.values()) {
            on[point.index] = (choice >>> point.index & 1) == 1;
        }
        if (points().isEmpty()) {
            // Every seed tests something.
            on[(int) Long.remainderUnsigned(choice >>> 32, on.length)] = true;
        }
    }

    /** Pauses here if jitter is on, and on at this point. */
    static void pause(Point point) {
        Jitter jitter = ON;
        if (jitter != null) {
            jitter.sleep(point);
        }
    }

    /** The points this seed pauses at. */
    List<Point> points() {
        return Arrays.stream(Point.values()).filter(point -> on[point.index]).toList();
    }

    private void sleep(Point point) {
        long millis = millis(point, calls.getAndIncrement(point.index));
        if (millis == 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** The pause for the n-th call at the point: the same for every run with this seed. */
    long millis(Point point, long call) {
        if (!on[point.index]) {
            return 0;
        }
        long mixed = mix(seed ^ mix(point.index + 1L) ^ mix(~call));
        if ((mixed & 3) != 0) {
            return 0;
        }
        return Long.remainderUnsigned(mixed >>> 2, maxMillis + 1L);
    }

    /** MurmurHash3's 64-bit finalizer. */
    private static long mix(long value) {
        long z = value;
        z = (z ^ (z >>> 33)) * 0xff51afd7ed558ccdL;
        z = (z ^ (z >>> 33)) * 0xc4ceb9fe1a85ec53L;
        return z ^ (z >>> 33);
    }

    private static @Nullable Jitter fromProperties() {
        String value = System.getProperty(PROPERTY);
        if (value == null || value.isBlank() || value.equals("false")) {
            return null;
        }
        long seed = value.equals("random") || value.equals("true") ? ThreadLocalRandom.current().nextLong() : Long.parseLong(value.trim());
        int max = Integer.parseInt(System.getProperty(MAX_PROPERTY, String.valueOf(DEFAULT_MAX_MILLIS)).trim());
        Jitter jitter = new Jitter(seed, max);
        LOGGER.warn("Test jitter is on: pauses of up to {} ms at {}. Run again with -D{}={} -D{}={}",
            max, jitter.points(), PROPERTY, seed, MAX_PROPERTY, max);
        return jitter;
    }
}
