package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * How far a running task's handler says it has got, as it last reported with
 * {@link io.github.khopland.pgtasks.Work#progress(double, String)}. Only a task that is running
 * has one: a new attempt starts without it, and a finished task keeps none.
 *
 * @param fraction   how much is done, from 0 to 1, or null if the handler gave only a message
 * @param message    what it is doing, such as {@code "page 12/30"}, or null
 * @param reportedAt when the store recorded it: the engine writes a task's latest report at most
 *                   about once a second, so it may be a little behind the handler
 */
public record TaskProgress(@Nullable Double fraction, @Nullable String message, Instant reportedAt) {

    /** The longest message kept; a longer one is cut. */
    public static final int MAX_MESSAGE = 1_000;

    public TaskProgress {
        checkFraction(fraction);
        Objects.requireNonNull(reportedAt, "reportedAt");
    }

    /** Throws unless the fraction is null or a number from 0 to 1. */
    public static void checkFraction(@Nullable Double fraction) {
        if (fraction != null && !(fraction >= 0 && fraction <= 1)) {
            throw new IllegalArgumentException("A progress fraction is from 0 to 1, not " + fraction);
        }
    }

    /** The message as it is kept: at most {@value #MAX_MESSAGE} characters, or null. */
    public static @Nullable String storable(@Nullable String message) {
        if (message == null || message.length() <= MAX_MESSAGE) {
            return message;
        }
        int end = MAX_MESSAGE;
        if (Character.isHighSurrogate(message.charAt(end - 1))) {
            end--;
        }
        return message.substring(0, end);
    }
}
