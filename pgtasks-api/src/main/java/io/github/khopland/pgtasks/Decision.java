package io.github.khopland.pgtasks;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * What happened to a task. Only {@link #success()} continues: its downstream work is enqueued.
 *
 * <p>When several sources decide on the same task (a handler and the batch resources that
 * review it), the most severe decision wins, in this order:
 * {@code cancelled > failed > suspended > later > filtered > success}. Between two delays, the longer one wins;
 * between two failures, the first, with the longer of their minimum delays.
 */
public sealed interface Decision {

    /** Done. Downstream work is enqueued. */
    static Decision success() {
        return Success.INSTANCE;
    }

    /**
     * Done, with a result to keep on the task, such as a receipt or a reference in another
     * system: stored in {@code pgtasks.task.output}, shown by {@code admin().find(id)}. The engine
     * keeps the first 65,536 characters of a longer one, with a note of how many more there were;
     * put a document elsewhere and keep a reference to it here.
     */
    static Decision success(String output) {
        return new Success(Objects.requireNonNull(output, "output"));
    }

    /** Irrelevant, so processing stops here. Not a failure, and nothing downstream runs. */
    static Decision filtered(@Nullable String reason) {
        return new Filtered(reason);
    }

    /**
     * A prerequisite is missing; the task waits until it is released. An operator releases it
     * (the engine's {@code admin().release(...)}, the Actuator endpoint or the dashboard), or code
     * pushes it again with {@link Insertion#REPLACE}. Nothing releases it on its own, so use
     * {@link #later(Duration)} to wait for a time. Never uses up an attempt.
     */
    static Decision suspended() {
        return Suspended.INSTANCE;
    }

    /**
     * Not yet: the task runs again after the delay, at most a thousand years; to wait for
     * something rather than a time, use {@link #suspended()}. Never uses up an attempt. Like a delayed
     * push, it doesn't hold back later tasks under {@link Ordering#SINGULAR_BY_IDENTIFIER}.
     */
    static Decision later(Duration delay) {
        return new Later(delay);
    }

    /** Uses up an attempt; the topic's retry policy chooses between backoff and dead letter. */
    static Decision failed(Throwable cause) {
        return new Failed(messageOf(cause), cause, null);
    }

    /**
     * Like {@link #failed(Throwable)}, retried no sooner than {@code atLeast} from now, such as an
     * upstream's {@code Retry-After}: the topic's retry policy still decides whether the failure
     * counts, whether it is dead-lettered, and when it gives up, and the error is kept on the task
     * as with any failure. The retry waits the longer of the policy's backoff and {@code atLeast},
     * at most a thousand years.
     *
     * <pre>
     * catch (HttpClientErrorException.TooManyRequests e) {
     *     return Decision.failed(e, retryAfter(e));   // with Retry.notCounting(TooManyRequests.class), not counted
     * }
     * </pre>
     *
     * As a failure, it holds back later tasks under {@link Ordering#SINGULAR_BY_IDENTIFIER} while
     * it backs off. To wait without it being a failure, use {@link #later(Duration)}.
     */
    static Decision failed(Throwable cause, Duration atLeast) {
        return new Failed(messageOf(cause), cause, Objects.requireNonNull(atLeast, "atLeast"));
    }

    /**
     * The cause's message, or null if asking for it throws: the engine records failures with this
     * from its own catch blocks, where a second exception would lose the batch's completion.
     */
    private static @Nullable String messageOf(Throwable cause) {
        try {
            return cause.getMessage();
        } catch (RuntimeException | LinkageError | StackOverflowError e) {
            return null;
        }
    }

    /** Like {@link #failed(Throwable)}, with a message and no exception. */
    static Decision failed(String message) {
        return new Failed(message, null, null);
    }

    /** Like {@link #failed(Throwable, Duration)}, with a message and no exception: always counted. */
    static Decision failed(String message, Duration atLeast) {
        return new Failed(message, null, Objects.requireNonNull(atLeast, "atLeast"));
    }

    /**
     * Ends the task as {@link Outcome#CANCELLED}, as an operator's cancel does: not a failure, so
     * nothing retries it, and nothing downstream runs. The reason is kept on the task. A handler
     * returns it when it stops on {@link Work#cancelRequested()}; the engine records a task an
     * operator asked to stop as cancelled whatever its handler returned, so this is needed only to
     * cancel a task no one asked to stop, such as one whose order was withdrawn meanwhile.
     */
    static Decision cancelled(@Nullable String reason) {
        return new Cancelled(reason);
    }

    /** Whether downstream work is enqueued. */
    default boolean continues() {
        return this instanceof Success;
    }

    /** Higher is more severe. */
    int severity();

    /** The more severe of the two decisions. */
    static Decision merge(Decision left, Decision right) {
        if (left.severity() != right.severity()) {
            return left.severity() > right.severity() ? left : right;
        }
        return switch (left) {
            case Later(Duration delay) when right instanceof Later(Duration other) && other.compareTo(delay) > 0 -> right;
            case Failed failed when right instanceof Failed other && Failed.longer(other.atLeast(), failed.atLeast()) ->
                new Failed(failed.message(), failed.cause(), other.atLeast());
            default -> left;
        };
    }

    /** @param output what to keep on the task, or null */
    record Success(@Nullable String output) implements Decision {
        static final Success INSTANCE = new Success(null);

        @Override
        public int severity() {
            return 0;
        }
    }

    /** @param reason why the task wasn't needed, kept on the task, or null */
    record Filtered(@Nullable String reason) implements Decision {
        @Override
        public int severity() {
            return 1;
        }
    }

    /** @param delay how long the task waits before it runs again */
    record Later(Duration delay) implements Decision {
        public Later {
            Objects.requireNonNull(delay, "delay");
            Waits.checkDelay("delay", delay);
        }

        @Override
        public int severity() {
            return 2;
        }
    }

    /** Waits until it is released; see {@link #suspended()}. */
    record Suspended() implements Decision {
        static final Suspended INSTANCE = new Suspended();

        @Override
        public int severity() {
            return 3;
        }
    }

    /**
     * @param message the failure's message, kept on the task, or null
     * @param cause   what was thrown, if anything: its type decides whether the retry policy counts
     *                it or dead-letters at once
     * @param atLeast the shortest wait before the retry, or null for the policy's backoff alone
     */
    record Failed(@Nullable String message, @Nullable Throwable cause, @Nullable Duration atLeast) implements Decision {
        public Failed {
            Waits.checkDelay("atLeast", atLeast);
        }

        /** Whether {@code delay} is longer than {@code than}, a missing one being shortest. */
        private static boolean longer(@Nullable Duration delay, @Nullable Duration than) {
            return delay != null && (than == null || delay.compareTo(than) > 0);
        }

        @Override
        public int severity() {
            return 4;
        }
    }

    /** @param reason why the task was cancelled, kept on the task, or null */
    record Cancelled(@Nullable String reason) implements Decision {
        @Override
        public int severity() {
            return 5;
        }
    }
}
