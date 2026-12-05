package io.github.khopland.pgtasks;

import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

/**
 * How long finished tasks with a given {@link Outcome} are kept in history, counted from
 * completion:
 *
 * <ul>
 *   <li>{@link #none()} — never write history (ephemeral: deleted on completion / supersede);</li>
 *   <li>{@link #of(Duration)} — keep for a finite duration, from seconds or hours up to a thousand
 *       years;</li>
 *   <li>{@link #forever()} — keep indefinitely.</li>
 * </ul>
 */
public final class Retention {

    /** The longest finite retention, matching {@link Waits#MAX_DELAY}: a thousand years. */
    public static final Duration MAX_DURATION = Waits.MAX_DELAY;

    private static final Retention NONE = new Retention(Duration.ZERO);
    private static final Retention FOREVER = new Retention(null);
    private static final Pattern SHORT = Pattern.compile("\\s*(\\d+)\\s*(ms|s|m|h|d)\\s*");

    private final @Nullable Duration duration;

    private Retention(@Nullable Duration duration) {
        this.duration = duration;
    }

    /** Never write finished history for this outcome. */
    public static Retention none() {
        return NONE;
    }

    /** Keep finished history for this outcome indefinitely. */
    public static Retention forever() {
        return FOREVER;
    }

    /**
     * Keep finished history for {@code duration}, or never write it when {@code duration} is
     * {@link Duration#ZERO}.
     *
     * @throws IllegalArgumentException if negative or longer than {@link #MAX_DURATION}
     */
    public static Retention of(Duration duration) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("retention must not be negative, not " + duration);
        }
        if (duration.isZero()) {
            return NONE;
        }
        if (duration.compareTo(MAX_DURATION) > 0) {
            throw new IllegalArgumentException("retention must be at most a thousand years (" + MAX_DURATION + "), not " + duration
                + "; to keep it forever, use Retention.forever()");
        }
        return new Retention(duration);
    }

    /** Keep finished history for {@code days} days ({@code 0} returns {@link #none()}). */
    public static Retention ofDays(long days) {
        if (days < 0) {
            throw new IllegalArgumentException("retention days must not be negative, not " + days);
        }
        return of(Duration.ofDays(days));
    }

    /**
     * Parses a retention value: {@code "forever"}, {@code "none"}, shorthand durations
     * ({@code "0s"}, {@code "0d"}, {@code "30m"}, {@code "6h"}, {@code "30d"}), or ISO-8601
     * durations ({@code "PT0S"}, {@code "PT1H"}, {@code "P30D"}, {@code "P0D"}).
     */
    public static Retention parse(String text) {
        Objects.requireNonNull(text, "text");
        String trimmed = text.trim();
        String lower = trimmed.toLowerCase(Locale.ROOT);
        if (lower.equals("forever")) {
            return FOREVER;
        }
        if (lower.equals("none") || lower.equals("0")) {
            return NONE;
        }
        Matcher matcher = SHORT.matcher(lower);
        if (matcher.matches()) {
            long value = Long.parseLong(matcher.group(1));
            Duration parsed = switch (matcher.group(2)) {
                case "ms" -> Duration.ofMillis(value);
                case "s" -> Duration.ofSeconds(value);
                case "m" -> Duration.ofMinutes(value);
                case "h" -> Duration.ofHours(value);
                case "d" -> Duration.ofDays(value);
                default -> throw new IllegalArgumentException("Invalid retention '" + text + "'");
            };
            return of(parsed);
        }
        try {
            return of(Duration.parse(trimmed));
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid retention '" + text + "': expected forever, none, a duration such as 1h or 30d, or ISO-8601 (PT1H, P30D)", e);
        }
    }

    /** Whether finished tasks with this outcome are not written to history at all. */
    public boolean isNone() {
        return duration != null && duration.isZero();
    }

    /** Whether finished tasks with this outcome are kept indefinitely. */
    public boolean isForever() {
        return duration == null;
    }

    /** The retention duration ({@link Duration#ZERO} for {@link #none()}), or {@code null} for {@link #forever()}. */
    public @Nullable Duration duration() {
        return duration;
    }

    /** The retention duration, or empty for {@link #forever()}. */
    public Optional<Duration> findDuration() {
        return Optional.ofNullable(duration);
    }

    /**
     * Canonical representation: {@code "forever"}, {@code "PT0S"} for {@link #none()},
     * {@code "P<n>D"} for exact whole days, or {@link Duration#toString()} otherwise. Every
     * formatted value round-trips through {@link #parse(String)}.
     */
    public String format() {
        if (duration == null) {
            return "forever";
        }
        if (duration.isZero()) {
            return "PT0S";
        }
        long days = duration.toDays();
        if (days > 0 && duration.equals(Duration.ofDays(days))) {
            return "P" + days + "D";
        }
        return duration.toString();
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Retention that && Objects.equals(duration, that.duration);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(duration);
    }

    @Override
    public String toString() {
        return format();
    }
}
