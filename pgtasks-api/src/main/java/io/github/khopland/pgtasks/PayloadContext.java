package io.github.khopland.pgtasks;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Where a value a codec is encoding will be stored: the topic and identifier of the task it is
 * the payload of, and the task's headers. A codec reads it with {@link #current()}, for instance to
 * pick an encryption key by tenant or customer from the identifier, where the payload doesn't say.
 *
 * <p>The engine sets it while it encodes a push's payload (the topic, the task's identifier and the
 * headers the push gave it) and an operator's edited payload. An extension that encodes values of
 * its own sets it as well: {@code pgtasks-flow} sets the workflow's driver topic and the run's key
 * while it encodes a run's input, output, step results, published values and signals.
 *
 * @param topic      the topic, or null for a value that belongs to none
 * @param identifier the task's identifier, or a workflow run's key
 * @param headers    the task's headers, as the push gave them
 */
public record PayloadContext(@Nullable String topic, String identifier, Map<String, String> headers) {

    private static final ScopedValue<PayloadContext> CURRENT = ScopedValue.newInstance();

    /** Copies the headers. */
    public PayloadContext {
        Objects.requireNonNull(identifier, "identifier");
        headers = Map.copyOf(headers);
    }

    /** A context with no headers. */
    public static PayloadContext of(@Nullable String topic, String identifier) {
        return new PayloadContext(topic, identifier, Map.of());
    }

    /** The context of the value being encoded on this thread, if anyone set one. */
    public static Optional<PayloadContext> current() {
        return CURRENT.isBound() ? Optional.of(CURRENT.get()) : Optional.empty();
    }

    /** Runs {@code work} with this as the {@linkplain #current() current} context. */
    public <R, X extends Throwable> R call(ScopedValue.CallableOp<? extends R, X> work) throws X {
        return ScopedValue.where(CURRENT, this).call(work);
    }
}
