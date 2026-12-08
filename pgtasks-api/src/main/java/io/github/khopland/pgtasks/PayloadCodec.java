package io.github.khopland.pgtasks;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;
import java.util.function.Function;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import org.jspecify.annotations.Nullable;

/**
 * Turns payloads into the text stored in the task table's {@code payload} column and back. Binary
 * formats, such as Protobuf or Avro, go through {@link #binary}.
 */
public interface PayloadCodec<T> {

    /** Prefix written before Base64-encoded GZIP bytes by {@link #gzip(PayloadCodec)}. */
    String GZIP_PREFIX = "gzip:";

    /** Maximum decompressed size (64 MiB) accepted by {@link #gzip(PayloadCodec)} to guard against decompression bombs. */
    int MAX_GZIP_BYTES = 64 * 1024 * 1024;

    /** Default minimum encoded length before {@link #gzip(PayloadCodec)} compresses. */
    int DEFAULT_GZIP_MIN_LENGTH = 512;

    /** The text to store for a payload. */
    String encode(T payload);

    /**
     * The payload stored as this text. A codec that can't decode it throws, and the task becomes a
     * dead letter at once; one that throws {@link PayloadShreddedException}, because the key the
     * payload was encrypted with was deleted, finishes the task as {@link Outcome#FILTERED} instead.
     */
    T decode(String data);

    /**
     * Decodes {@code data} using the {@code payload_type} stored when the task was written (or
     * {@code null} if none was stored), allowing versioned codecs to dispatch across schema
     * versions. Defaults to {@link #decode(String)}.
     */
    default T decode(String data, @Nullable String payloadType) {
        return decode(data);
    }

    /**
     * The text to store for a payload given as text in the format underneath this codec's own
     * changes to it, such as the JSON an operator typed: for most codecs the text itself, which is
     * the default. A codec that compresses or encrypts what it stores does the same to the text, so
     * an operator's edit is stored as the codec's own writes are. Text the codec already wrote is
     * kept as it is. {@link #decode(String, String)} reads what this returns.
     */
    default String encodeText(String text) {
        return text;
    }

    /** Stored in {@code payload_type}, for versioning. {@code null} by default. */
    default @Nullable String type() {
        return null;
    }

    /** Strings as they are. */
    static PayloadCodec<String> string() {
        return of(Function.identity(), Function.identity());
    }

    /**
     * Wraps {@code delegate} with transparent GZIP + Base64 compression for encoded payloads of at
     * least {@value #DEFAULT_GZIP_MIN_LENGTH} characters (shorter payloads are stored uncompressed
     * unless they begin with {@value #GZIP_PREFIX}). Decoding accepts both compressed payloads and
     * plain uncompressed payloads from before compression was enabled, so it can be rolled out
     * safely while existing tasks are in the queue.
     */
    static <T> PayloadCodec<T> gzip(PayloadCodec<T> delegate) {
        return gzip(delegate, DEFAULT_GZIP_MIN_LENGTH);
    }

    /**
     * Like {@link #gzip(PayloadCodec)}, compressing encoded payloads whose length is at least
     * {@code minLength} characters (or {@code 0} to always compress).
     */
    static <T> PayloadCodec<T> gzip(PayloadCodec<T> delegate, int minLength) {
        Objects.requireNonNull(delegate, "delegate");
        if (minLength < 0) {
            throw new IllegalArgumentException("minLength must not be negative, not " + minLength);
        }
        return new PayloadCodec<>() {
            @Override
            public String encode(T payload) {
                String raw = delegate.encode(payload);
                if (raw.length() < minLength && !raw.startsWith(GZIP_PREFIX)) {
                    return raw;
                }
                return compress(raw);
            }

            private String compress(String raw) {
                byte[] utf8 = raw.getBytes(StandardCharsets.UTF_8);
                ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(64, utf8.length / 2));
                try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
                    gzip.write(utf8);
                } catch (IOException e) {
                    throw new IllegalStateException("Could not compress payload: " + e.getMessage(), e);
                }
                return GZIP_PREFIX + Base64.getEncoder().encodeToString(out.toByteArray());
            }

            @Override
            public String encodeText(String text) {
                if (text.startsWith(GZIP_PREFIX)) {
                    return text;
                }
                String raw = delegate.encodeText(text);
                return raw.length() < minLength ? raw : compress(raw);
            }

            @Override
            public T decode(String data) {
                return delegate.decode(decompress(data));
            }

            @Override
            public T decode(String data, @Nullable String payloadType) {
                return delegate.decode(decompress(data), payloadType);
            }

            private String decompress(String data) {
                if (!data.startsWith(GZIP_PREFIX)) {
                    return data;
                }
                byte[] compressed;
                try {
                    compressed = Base64.getDecoder().decode(data.substring(GZIP_PREFIX.length()));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("Could not decode compressed payload: " + e.getMessage(), e);
                }
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buffer = new byte[8192];
                try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
                    int read;
                    while ((read = gzip.read(buffer)) != -1) {
                        if (out.size() + read > MAX_GZIP_BYTES) {
                            throw new IllegalArgumentException("Decompressed payload exceeds limit of " + MAX_GZIP_BYTES + " bytes");
                        }
                        out.write(buffer, 0, read);
                    }
                } catch (IOException e) {
                    throw new IllegalArgumentException("Could not decompress payload: " + e.getMessage(), e);
                }
                return out.toString(StandardCharsets.UTF_8);
            }

            @Override
            public @Nullable String type() {
                return delegate.type();
            }
        };
    }

    /**
     * A codec for a binary format, stored as Base64 text (RFC 4648, with padding): a third larger
     * than the bytes, and opaque in SQL and in the endpoint, but every store, view and tool reads
     * it as it reads any payload. For instance, with Protobuf,
     * {@code PayloadCodec.binary(Invoice::toByteArray, Invoice::parseFrom)}: a parser that throws,
     * checked exceptions included, makes the task a dead letter at once, as any payload that can't
     * be decoded does. Give it a {@link #type()} by wrapping it if the format is versioned.
     */
    static <T> PayloadCodec<T> binary(Function<T, byte[]> encoder, BinaryDecoder<T> decoder) {
        Objects.requireNonNull(encoder, "encoder");
        Objects.requireNonNull(decoder, "decoder");
        return of(payload -> Base64.getEncoder().encodeToString(encoder.apply(payload)), data -> {
            byte[] bytes = Base64.getDecoder().decode(data);
            try {
                return decoder.decode(bytes);
            } catch (RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new IllegalArgumentException("Could not decode the payload: " + e.getMessage(), e);
            }
        });
    }

    /** Reads a payload from its bytes, for {@link #binary}; it may throw, as Protobuf's {@code parseFrom} does. */
    @FunctionalInterface
    interface BinaryDecoder<T> {
        /** The payload these bytes hold. */
        T decode(byte[] bytes) throws Exception;
    }

    /** Byte arrays as they are, stored as Base64 text; see {@link #binary}. */
    static PayloadCodec<byte[]> bytes() {
        return binary(Function.identity(), bytes -> bytes);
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
