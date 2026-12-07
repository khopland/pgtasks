package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Predicate;

/**
 * How a step is tried again when it throws: how many attempts, how long between them, and which
 * failures are worth another. The default is three attempts, a second apart and then doubling,
 * for any exception. Attempts wait on the activation's thread, so keep the backoff short.
 *
 * @param attempts how many times to run it at most, at least 1
 * @param backoff  the wait after the first failure
 * @param maxBackoff the longest wait
 * @param retryOn  which failures are tried again; the others are journaled at once
 */
public record StepOptions(int attempts, Duration backoff, Duration maxBackoff, Predicate<? super Exception> retryOn) {

    /** Three attempts, from a second apart. */
    public static final StepOptions DEFAULT = new StepOptions(3, Duration.ofSeconds(1), Duration.ofSeconds(5), any -> true);

    /** Checks the values. */
    public StepOptions {
        Objects.requireNonNull(backoff, "backoff");
        Objects.requireNonNull(maxBackoff, "maxBackoff");
        Objects.requireNonNull(retryOn, "retryOn");
        if (attempts < 1) {
            throw new IllegalArgumentException("A step runs at least once: attempts must be at least 1, not " + attempts);
        }
        if (backoff.isNegative() || maxBackoff.compareTo(backoff) < 0) {
            throw new IllegalArgumentException("Backoff must be zero or more and at most maxBackoff: " + backoff + ", " + maxBackoff);
        }
    }

    /** One attempt: the first failure is journaled. */
    public static StepOptions once() {
        return DEFAULT.attempts(1);
    }

    /** With this many attempts at most. */
    public StepOptions attempts(int attempts) {
        return new StepOptions(attempts, backoff, maxBackoff, retryOn);
    }

    /** With this backoff, doubling up to {@code max}. */
    public StepOptions backoff(Duration first, Duration max) {
        return new StepOptions(attempts, first, max, retryOn);
    }

    /** Trying again only failures that pass the test. */
    public StepOptions retryOn(Predicate<? super Exception> test) {
        return new StepOptions(attempts, backoff, maxBackoff, test);
    }

    /** The wait after this many failures. */
    Duration delayAfter(int failures) {
        long millis = backoff.toMillis();
        for (int i = 1; i < failures && millis < maxBackoff.toMillis(); i++) {
            millis *= 2;
        }
        return Duration.ofMillis(Math.min(millis, maxBackoff.toMillis()));
    }
}
