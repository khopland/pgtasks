package io.github.khopland.pgtasks.flow;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * A signal's name and payload type: what {@link Flows#signal} sends a run and {@link Flow#await}
 * waits for. Declare one per kind of message a workflow waits for, such as an approval.
 *
 * <pre>{@code
 * static final SignalRef<Approval> APPROVAL = SignalRef.of("approval", Approval.class);
 * }</pre>
 *
 * @param name letters, digits, {@code .}, {@code _} and {@code -}, at most 100 characters
 * @param type the payload's type, encoded with the engine's codecs
 */
public record SignalRef<T>(String name, Class<T> type) {

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._-]{1,100}");

    /** Checks the name and type. */
    public SignalRef {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("A signal's name is letters, digits, '.', '_' and '-', at most 100 characters: not '"
                + name + "'");
        }
    }

    /** A signal by this name, carrying a {@code T}. */
    public static <T> SignalRef<T> of(String name, Class<T> type) {
        return new SignalRef<>(name, type);
    }

    @Override
    public String toString() {
        return name;
    }
}
