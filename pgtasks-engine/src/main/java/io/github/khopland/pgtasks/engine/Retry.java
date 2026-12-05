package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * How failed attempts are retried: exponential backoff with jitter, until the task has used up
 * its attempts or its time budget, or forever. A task that gives up is dead-lettered: it stays
 * failed in the queue until someone revives or discards it.
 *
 * <pre>
 * Retry.standard()                                                   // 10 s doubling to 30 min, gives up after 7 days
 * Retry.exponential(Duration.ofSeconds(5), Duration.ofMinutes(10))   // the same budget, another ramp
 *     .giveUpAfter(Duration.ofDays(1))
 * Retry.exponential(Duration.ofSeconds(10), Duration.ofMinutes(30)).forever()   // 1.x: never gives up
 * Retry.none()                                                       // dead letter at the first failure
 * </pre>
 *
 * A short outage then costs a few quick retries, a long one a retry every half hour, and a task
 * that fails because of a bug runs again once the fix is deployed, as long as that is within the
 * budget.
 *
 * <p>Failures can be classified by type ({@link #notCounting(Class[])}, {@link #deadLetterAt(Class[])})
 * or by a test of the exception ({@link #notCountingWhen}, {@link #deadLetterWhen}), such as of an
 * HTTP status or an SQLState. Two policies are equal when their settings are and they classify by
 * the same types and the same test instances: a lambda is equal only to itself.
 */
public final class Retry {

    private static final Logger LOGGER = LoggerFactory.getLogger(Retry.class);

    /** Marker for a retry policy with no fixed attempt limit. */
    public static final int FOREVER = Integer.MAX_VALUE;

    /** The longest backoff, as long as the longest {@link io.github.khopland.pgtasks.Decision#later} delay. */
    private static final Duration MAX_BACKOFF = Duration.ofDays(365_250);

    private final int maxAttempts;
    private final Duration initial;
    private final double multiplier;
    private final Duration max;
    private final double jitter;
    private final @Nullable Duration budget;
    private final List<Predicate<? super Throwable>> notCounting;
    private final List<Predicate<? super Throwable>> deadLetter;

    /** What a failure means for its task. */
    enum Kind {
        /** Uses up an attempt. */
        COUNTED,
        /** Retried without using up an attempt. */
        NOT_COUNTED,
        /** Dead-lettered at once. */
        DEAD_LETTER
    }

    private Retry(int maxAttempts, Duration initial, double multiplier, Duration max, double jitter, @Nullable Duration budget,
                  List<Predicate<? super Throwable>> notCounting, List<Predicate<? super Throwable>> deadLetter) {
        Objects.requireNonNull(initial, "initial");
        Objects.requireNonNull(max, "max");
        List<Predicate<? super Throwable>> copiedNotCounting = List.copyOf(notCounting);
        List<Predicate<? super Throwable>> copiedDeadLetter = List.copyOf(deadLetter);
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }
        if (initial.isNegative() || max.compareTo(initial) < 0) {
            throw new IllegalArgumentException("need 0 <= initial <= max");
        }
        if (max.compareTo(MAX_BACKOFF) > 0) {
            // The store adds the backoff to its clock: a longer one would fail the batch's completion.
            throw new IllegalArgumentException("the max backoff must be at most a thousand years (" + MAX_BACKOFF + ")");
        }
        if (multiplier < 1) {
            throw new IllegalArgumentException("multiplier must be at least 1");
        }
        if (jitter < 0 || jitter > 1) {
            throw new IllegalArgumentException("jitter must be between 0 and 1");
        }
        if (budget != null) {
            if (!budget.isPositive()) {
                throw new IllegalArgumentException("a time budget must be positive");
            }
            if (initial.isZero()) {
                throw new IllegalArgumentException("a time budget needs a backoff above zero");
            }
            maxAttempts = FOREVER;
        }
        this.maxAttempts = maxAttempts;
        this.initial = initial;
        this.multiplier = multiplier;
        this.max = max;
        this.jitter = jitter;
        this.budget = budget;
        this.notCounting = copiedNotCounting;
        this.deadLetter = copiedDeadLetter;
    }

    /** Counted attempts before the task is dead-lettered; {@link #FOREVER} for never, which a time budget also has. */
    public int maxAttempts() {
        return maxAttempts;
    }

    /** Backoff after the first failure. */
    public Duration initial() {
        return initial;
    }

    /** Growth per further failure. */
    public double multiplier() {
        return multiplier;
    }

    /** Upper bound for the backoff. */
    public Duration max() {
        return max;
    }

    /** Fraction of the backoff that is randomized, 0 to 1. */
    public double jitter() {
        return jitter;
    }

    /** How long a task keeps trying after its first failure, if the policy is a time budget; null if it is a number of attempts. */
    public @Nullable Duration budget() {
        return budget;
    }

    /** 10 s, doubling to a 30 min cap, with 20 % jitter; gives up after 7 days (about 343 attempts). */
    public static Retry standard() {
        return exponential(Duration.ofSeconds(10), Duration.ofMinutes(30));
    }

    /**
     * Backoff from {@code first}, doubling up to {@code cap}, with 20 % jitter, giving up after 7
     * days unless changed with {@link #giveUpAfter}, {@link #forever()} or {@link #attempts}.
     */
    public static Retry exponential(Duration first, Duration cap) {
        return new Retry(FOREVER, first, 2, cap, 0.2, Duration.ofDays(7), List.of(), List.of());
    }

    /** Dead-letters a task at its first failure. */
    public static Retry none() {
        return new Retry(1, Duration.ZERO, 1, Duration.ZERO, 0, null, List.of(), List.of());
    }

    /** Keeps trying for this long after the first failure, then dead-letters the task. */
    public Retry giveUpAfter(Duration budget) {
        return new Retry(1, initial, multiplier, max, jitter, Objects.requireNonNull(budget, "budget"), notCounting, deadLetter);
    }

    /** Never gives up: a failing task retries at the capped backoff until it succeeds. */
    public Retry forever() {
        return new Retry(FOREVER, initial, multiplier, max, jitter, null, notCounting, deadLetter);
    }

    /** Gives up after this many counted attempts. */
    public Retry attempts(int maxAttempts) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, null, notCounting, deadLetter);
    }

    /** How much each backoff grows over the one before, 2 by default. */
    public Retry withMultiplier(double multiplier) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, budget, notCounting, deadLetter);
    }

    /** The share of each backoff that is random, 0 to 1; 0.2 by default. */
    public Retry withJitter(double jitter) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, budget, notCounting, deadLetter);
    }

    /** Another ramp, keeping how the policy gives up; a time budget is worked out again. */
    public Retry withBackoff(Duration first, Duration cap) {
        return new Retry(maxAttempts, first, multiplier, cap, jitter, budget, notCounting, deadLetter);
    }

    /**
     * Failures caused by these types, anywhere in the cause chain, don't use up an attempt: a
     * connection refused, a timeout, anything that says a downstream system is down rather than
     * the task is wrong. They are retried with backoff.
     */
    @SafeVarargs
    public final Retry notCounting(Class<? extends Throwable>... types) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, budget, append(notCounting, instancesOf(types)), deadLetter);
    }

    /**
     * Failures with an exception anywhere in their cause chain that passes the test don't use up
     * an attempt, as with {@link #notCounting(Class[])}:
     *
     * <pre>
     * Retry.standard().notCountingWhen(e -&gt; e instanceof HttpStatusCodeException http
     *     &amp;&amp; (http.getStatusCode().value() == 429 || http.getStatusCode().is5xxServerError()))
     * </pre>
     *
     * A test that throws counts as not passing. A lambda is equal only to itself, and so is a
     * policy with one; see {@link Retry}.
     */
    public Retry notCountingWhen(Predicate<? super Throwable> test) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, budget, append(notCounting, List.of(Objects.requireNonNull(test, "test"))),
            deadLetter);
    }

    /**
     * Failures caused by these types, anywhere in the cause chain, dead-letter the task at once,
     * such as bad input. Checked before the failures that don't count.
     */
    @SafeVarargs
    public final Retry deadLetterAt(Class<? extends Throwable>... types) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, budget, notCounting, append(deadLetter, instancesOf(types)));
    }

    /**
     * Failures with an exception anywhere in their cause chain that passes the test dead-letter
     * the task at once, as with {@link #deadLetterAt(Class[])}, and before the failures that don't
     * count:
     *
     * <pre>
     * Retry.standard().deadLetterWhen(e -&gt; e instanceof HttpStatusCodeException http &amp;&amp; http.getStatusCode().value() == 400)
     * </pre>
     *
     * A test that throws counts as not passing. A lambda is equal only to itself, and so is a
     * policy with one; see {@link Retry}.
     */
    public Retry deadLetterWhen(Predicate<? super Throwable> test) {
        return new Retry(maxAttempts, initial, multiplier, max, jitter, budget, notCounting,
            append(deadLetter, List.of(Objects.requireNonNull(test, "test"))));
    }

    /**
     * What a failure with this cause means, by the exceptions anywhere in its cause chain. A payload
     * the codec can't decode is always dead-lettered at once: retrying won't change it.
     */
    Kind classify(@Nullable Throwable cause) {
        if (cause instanceof UndecodablePayload || matches(cause, deadLetter)) {
            return Kind.DEAD_LETTER;
        }
        return matches(cause, notCounting) ? Kind.NOT_COUNTED : Kind.COUNTED;
    }

    /**
     * The backoff after an uncounted failure. A policy without a backoff, such as {@link #none()},
     * would retry at once, again and again, so those back off as the standard policy does.
     */
    Duration uncountedBackoff(int failures, RandomGenerator random) {
        return initial.isZero() ? standard().backoff(failures, random) : backoff(failures, random);
    }

    private static boolean matches(@Nullable Throwable cause, List<Predicate<? super Throwable>> tests) {
        if (tests.isEmpty()) {
            return false;
        }
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable current = cause; current != null && seen.add(current); current = current.getCause()) {
            for (Predicate<? super Throwable> test : tests) {
                if (passes(test, current)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Whether the exception passes the test; not if the test throws. The engine classifies a
     * failure while it builds the batch's completion, where an exception would lose it.
     */
    private static boolean passes(Predicate<? super Throwable> test, Throwable exception) {
        try {
            return test.test(exception);
        } catch (RuntimeException | LinkageError | StackOverflowError e) {
            LOGGER.warn("A retry classification test threw on a {}; taken as not matching", exception.getClass().getName(), e);
            return false;
        }
    }

    @SafeVarargs
    private static List<Predicate<? super Throwable>> instancesOf(Class<? extends Throwable>... types) {
        List<Predicate<? super Throwable>> tests = new ArrayList<>();
        for (Class<? extends Throwable> type : types) {
            tests.add(new InstanceOf(Objects.requireNonNull(type, "type")));
        }
        return tests;
    }

    private static List<Predicate<? super Throwable>> append(List<Predicate<? super Throwable>> list, List<Predicate<? super Throwable>> more) {
        List<Predicate<? super Throwable>> all = new ArrayList<>(list);
        all.addAll(more);
        return all;
    }

    /** The test {@link #notCounting(Class[])} and {@link #deadLetterAt(Class[])} add: equal by type, unlike a lambda. */
    private record InstanceOf(Class<? extends Throwable> type) implements Predicate<Throwable> {
        @Override
        public boolean test(Throwable exception) {
            return type.isInstance(exception);
        }

        @Override
        public String toString() {
            return type.getName();
        }
    }

    /** Whether the policy never gives up: no limit on attempts and no time budget. */
    public boolean isForever() {
        return maxAttempts == FOREVER && budget == null;
    }

    /**
     * Whether a counted failure of this attempt is retried after {@code backoff}: attempts are
     * left, and with a time budget, the retry starts within it.
     *
     * @param firstFailedAt when the task first failed, or null if this is its first failure
     */
    boolean allowsAnotherAfter(int attempt, @Nullable Instant firstFailedAt, Instant now, Duration backoff) {
        if (attempt >= maxAttempts) {
            return false;
        }
        if (budget == null) {
            return true;
        }
        Instant start = firstFailedAt == null ? now : firstFailedAt;
        return !now.plus(backoff).isAfter(start.plus(budget));
    }

    /**
     * About how many attempts a time budget allows when every run fails at once at the nominal
     * backoff; {@link #maxAttempts} otherwise.
     */
    int nominalAttempts() {
        return budget == null ? maxAttempts : attemptsWithin(budget, initial, multiplier, max);
    }

    /** The backoff after the given failed attempt, starting at 1. */
    Duration backoff(int attempt, RandomGenerator random) {
        double nanos = nominal(attempt, initial, multiplier, max);
        if (jitter > 0) {
            nanos = nanos * (1 - jitter) + nanos * jitter * random.nextDouble();
        }
        return Duration.ofSeconds((long) (nanos / 1e9), (long) (nanos % 1e9));
    }

    /** "for 7 days after the first failure (about 343 attempts), from PT10S x2.0 up to PT30M", for the effective settings. */
    public String describe() {
        if (maxAttempts == 1) {
            return "none: dead letter at the first failure";
        }
        String ramp = "from " + initial + " x" + multiplier + " up to " + max;
        if (isForever()) {
            return "forever, " + ramp;
        }
        if (budget != null) {
            String time = budget.toSeconds() % 86_400 == 0 ? budget.toDays() + (budget.toDays() == 1 ? " day" : " days") : budget.toString();
            int attempts = nominalAttempts();
            return "for " + time + " after the first failure (about " + attempts + (attempts == 1 ? " attempt), " : " attempts), ") + ramp;
        }
        return maxAttempts + " attempts, " + ramp;
    }

    /** The backoff after the attempt, before jitter, in nanoseconds. */
    private static double nominal(int attempt, Duration initial, double multiplier, Duration max) {
        return Math.min(nanos(initial) * Math.pow(multiplier, Math.max(0, attempt - 1)), nanos(max));
    }

    /**
     * A duration in nanoseconds, as a double: {@link Duration#toNanos()} overflows a long past 292
     * years, and backoffs and budgets go up to a thousand.
     */
    private static double nanos(Duration duration) {
        return duration.getSeconds() * 1e9 + duration.getNano();
    }

    /** The attempts whose nominal backoffs, added up, fit in the budget: the first plus each retry. */
    private static int attemptsWithin(Duration budget, Duration initial, double multiplier, Duration max) {
        double left = nanos(budget);
        long attempts = 1;
        while (true) {
            double next = nominal((int) Math.min(attempts, Integer.MAX_VALUE), initial, multiplier, max);
            if (next >= nanos(max)) {
                // At the cap: every further retry waits as long, so count them at once.
                attempts += (long) (left / next);
                return (int) Math.min(attempts, FOREVER - 1);
            }
            if (next > left) {
                return (int) attempts;
            }
            left -= next;
            attempts++;
        }
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Retry that
            && maxAttempts == that.maxAttempts
            && initial.equals(that.initial)
            && Double.compare(multiplier, that.multiplier) == 0
            && max.equals(that.max)
            && Double.compare(jitter, that.jitter) == 0
            && Objects.equals(budget, that.budget)
            && notCounting.equals(that.notCounting)
            && deadLetter.equals(that.deadLetter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(maxAttempts, initial, multiplier, max, jitter, budget, notCounting, deadLetter);
    }

    @Override
    public String toString() {
        return "Retry[maxAttempts=" + maxAttempts + ", initial=" + initial + ", multiplier=" + multiplier
            + ", max=" + max + ", jitter=" + jitter + ", budget=" + budget
            + ", notCounting=" + notCounting + ", deadLetter=" + deadLetter + "]";
    }
}
