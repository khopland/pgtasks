package io.github.khopland.pgtasks.spi;

import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * One value an extension keeps in the store, by its key; see
 * {@link TaskStore#extensionEntry}. Extensions get it through the engine's {@code ExtensionData}.
 */
public final class ExtensionEntry {

    /** The longest key, in characters: short enough to name in a notification. */
    public static final int MAX_KEY = 200;

    /** The longest value, in characters. */
    public static final int MAX_VALUE = 65_536;

    private final String key;
    private final String value;
    private final long version;
    private final Instant updatedAt;
    private final @Nullable Instant expiresAt;

    /** Creates a permanent entry (with no expiry). */
    public ExtensionEntry(String key, String value, long version, Instant updatedAt) {
        this(key, value, version, updatedAt, null);
    }

    /**
     * Creates an entry.
     *
     * @param key       unique per extension, at most {@value #MAX_KEY} characters
     * @param value     text the extension encodes as it likes, at most {@value #MAX_VALUE} characters
     * @param version   new on each write, higher than any the store gave before, for a write that
     *                  only succeeds if nobody wrote in between
     * @param updatedAt when it was last written, by the store's clock
     * @param expiresAt when the entry expires by the store's clock, or null if it does not expire
     */
    public ExtensionEntry(String key, String value, long version, Instant updatedAt, @Nullable Instant expiresAt) {
        this.key = Objects.requireNonNull(key, "key");
        this.value = Objects.requireNonNull(value, "value");
        this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
        if (version < 1) {
            throw new IllegalArgumentException("An entry's version is 1 or more, not " + version);
        }
        this.version = version;
        this.expiresAt = expiresAt;
    }

    /** Unique per extension, at most {@value #MAX_KEY} characters. */
    public String key() {
        return key;
    }

    /** Text the extension encodes as it likes, at most {@value #MAX_VALUE} characters. */
    public String value() {
        return value;
    }

    /** Positive and new on each write: higher than any version the store gave before, for any key. */
    public long version() {
        return version;
    }

    /** When this entry was last written, by the store's clock. */
    public Instant updatedAt() {
        return updatedAt;
    }

    /** When this entry expires by the store's clock, or null if it has no expiry. */
    public @Nullable Instant expiresAt() {
        return expiresAt;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof ExtensionEntry that
            && version == that.version
            && key.equals(that.key)
            && value.equals(that.value)
            && updatedAt.equals(that.updatedAt)
            && Objects.equals(expiresAt, that.expiresAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, value, version, updatedAt, expiresAt);
    }

    @Override
    public String toString() {
        return "ExtensionEntry[key=" + key + ", value=" + value + ", version=" + version
            + ", updatedAt=" + updatedAt + (expiresAt == null ? "" : ", expiresAt=" + expiresAt) + "]";
    }
}
