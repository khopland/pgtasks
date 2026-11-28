package io.github.khopland.pgtasks;

import java.util.Base64;
import java.util.Objects;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Turns payloads into the text stored in the task table's {@code payload} column and back. Binary
 * formats, such as Protobuf or Avro, go through {@link #binary}.
 */
public interface PayloadCodec<T> {

    /** The text to store for a payload. */
    String encode(T payload);

    /** The payload stored as this text. A codec that can't decode it throws, and the task becomes a dead letter at once. */
    T decode(String data);

    /** Stored in {@code payload_type}, for versioning. {@code null} by default. */
    default @Nullable String type() {
        return null;
    }

    /** Strings as they are. */
    static PayloadCodec<String> string() {
        return of(Function.identity(), Function.identity());
    }

    /**
     * A codec for a binary format, stored as Base64 text (RFC 4648, with padding): a third larger
     * than the bytes, and opaque in SQL and in the endpoint, but every store, view and tool reads
     * it as it reads any payload. For instance {@code PayloadCodec.binary(Invoice::toByteArray, Invoice::parseFrom)}
     * with a parser that throws no checked exception. Give it a {@link #type()} by wrapping it if
     * the format is versioned.
     */
    static <T> PayloadCodec<T> binary(Function<T, byte[]> encoder, Function<byte[], T> decoder) {
        Objects.requireNonNull(encoder, "encoder");
        Objects.requireNonNull(decoder, "decoder");
        return of(payload -> Base64.getEncoder().encodeToString(encoder.apply(payload)), data -> decoder.apply(Base64.getDecoder().decode(data)));
    }

    /** Byte arrays as they are, stored as Base64 text; see {@link #binary}. */
    static PayloadCodec<byte[]> bytes() {
        return binary(Function.identity(), Function.identity());
    }

    /** A codec from two functions, with no {@link #type()}. */
    static <T> PayloadCodec<T> of(Function<T, String> encoder, Function<String, T> decoder) {
        Objects.requireNonNull(encoder, "encoder");
        Objects.requireNonNull(decoder, "decoder");
        return new PayloadCodec<>() {
            @Override
            public String encode(T payload) {
                return encoder.apply(payload);
            }

            @Override
            public T decode(String data) {
                return decoder.apply(data);
            }
        };
    }
}
