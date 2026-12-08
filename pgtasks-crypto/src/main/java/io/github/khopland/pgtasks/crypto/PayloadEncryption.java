package io.github.khopland.pgtasks.crypto;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;

import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.PayloadShreddedException;
import io.github.khopland.pgtasks.engine.PayloadCodecs;

import org.jspecify.annotations.Nullable;

/**
 * Encrypts what codecs store, with AES-GCM from the JDK: wraps any codec so its text is encrypted
 * on the way to the store and decrypted on the way back. Each value is stored as
 * {@code pgtasks-enc:v1:<key id>:<Base64 of nonce, ciphertext and tag>}, so keys rotate: the
 * current key encrypts, and every key the {@link KeyProvider} still has decrypts. With a key per
 * subject ({@link SubjectResolver}), deleting a subject's keys shreds its values; decoding one
 * throws {@link PayloadShreddedException}, and the engine finishes such a task as filtered rather
 * than failing it.
 *
 * <p>Give the engine encrypting codecs for every type whose values are stored, so the payloads of
 * tasks and the values of workflows (inputs, outputs, step results, signals) are all encrypted:
 *
 * <pre>{@code
 * PayloadEncryption encryption = PayloadEncryption.builder(keys).subject(SubjectResolver.identifierPrefix('/')).build();
 * TaskEngine.builder()
 *     .codecs(encryption.codecs(new JacksonPayloadCodecs()))          // every type without a codec of its own
 *     .codec(String.class, encryption.codec(PayloadCodec.string()))   // strings, which aren't JSON
 *     ...
 * }</pre>
 *
 * <p>Compress before encrypting, never after: {@code encryption.codec(PayloadCodec.gzip(json))}.
 * The key id and the length of a value are in clear; the value isn't. AES-GCM with a random 96-bit
 * nonce is safe for about four billion values per key: rotate the shared key well before that.
 */
public final class PayloadEncryption {

    /** What every encrypted value starts with. */
    public static final String PREFIX = "pgtasks-enc:v1:";

    private static final String CIPHER = "AES/GCM/NoPadding";
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;

    private final KeyProvider keys;
    private final SubjectResolver subjects;
    private final boolean acceptPlaintext;
    private final SecureRandom random = new SecureRandom();

    private PayloadEncryption(Builder builder) {
        this.keys = builder.keys;
        this.subjects = builder.subjects;
        this.acceptPlaintext = builder.acceptPlaintext;
    }

    /** Encryption with these keys; every value without a subject unless {@link Builder#subject} says. */
    public static Builder builder(KeyProvider keys) {
        return new Builder(keys);
    }

    /** Encryption with these keys, and no subjects. */
    public static PayloadEncryption of(KeyProvider keys) {
        return builder(keys).build();
    }

    /** The codec, with what it stores encrypted. */
    public <T> PayloadCodec<T> codec(PayloadCodec<T> delegate) {
        return new Encrypting<>(Objects.requireNonNull(delegate, "delegate"));
    }

    /** These codecs, with what each stores encrypted: for {@code TaskEngineBuilder.codecs}. */
    public PayloadCodecs codecs(PayloadCodecs delegate) {
        Objects.requireNonNull(delegate, "delegate");
        return type -> {
            PayloadCodec<?> codec = delegate.codecFor(type);
            return codec == null ? null : codec(codec);
        };
    }

    /**
     * Encrypts text for a subject, or none: for text a codec doesn't write, such as a handler's
     * output ({@code Decision.success(output)}). {@link #decrypt} reads it.
     */
    public String encrypt(String text, @Nullable String subject) {
        Objects.requireNonNull(text, "text");
        return seal(text, keys.encryptionKey(subject));
    }

    /**
     * Decrypts text {@link #encrypt} or a codec of this wrote.
     *
     * @throws PayloadShreddedException if its key was deleted
     * @throws IllegalArgumentException if it isn't encrypted, or doesn't decrypt
     */
    public String decrypt(String stored) {
        Objects.requireNonNull(stored, "stored");
        if (!isEncrypted(stored)) {
            throw new IllegalArgumentException("The text isn't encrypted");
        }
        return open(stored);
    }

    /** Whether text is a value this encrypted: whether it starts with {@value #PREFIX}. */
    public static boolean isEncrypted(@Nullable String stored) {
        return stored != null && stored.startsWith(PREFIX);
    }

    /** The id of the key a value is encrypted with, or empty if it isn't encrypted. */
    public static Optional<String> keyId(@Nullable String stored) {
        if (stored == null || !isEncrypted(stored)) {
            return Optional.empty();
        }
        int end = stored.indexOf(':', PREFIX.length());
        return end < 0 ? Optional.empty() : Optional.of(stored.substring(PREFIX.length(), end));
    }

    /**
     * Whether a stored value is shredded: encrypted with a key the provider no longer has. For an
     * operator's view, which shows what is stored, and can say so rather than show ciphertext.
     */
    public boolean isShredded(@Nullable String stored) {
        return keyId(stored).map(id -> keys.decryptionKey(id).isEmpty()).orElse(false);
    }

    private String seal(String plaintext, DataKey key) {
        byte[] nonce = new byte[NONCE_BYTES];
        random.nextBytes(nonce);
        String header = PREFIX + key.id() + ":";
        try {
            Cipher cipher = Cipher.getInstance(CIPHER);
            cipher.init(Cipher.ENCRYPT_MODE, key.key(), new GCMParameterSpec(TAG_BITS, nonce));
            // The header is authenticated: a value can't be moved under another key id.
            cipher.updateAAD(header.getBytes(StandardCharsets.US_ASCII));
            byte[] sealed = cipher.doFinal(plaintext.getBytes(StandardCharsets.UTF_8));
            byte[] out = ByteBuffer.allocate(NONCE_BYTES + sealed.length).put(nonce).put(sealed).array();
            return header + Base64.getEncoder().withoutPadding().encodeToString(out);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Could not encrypt with key " + key.id() + ": " + e.getMessage(), e);
        }
    }

    private String open(String stored) {
        int end = stored.indexOf(':', PREFIX.length());
        if (end < 0) {
            throw new IllegalArgumentException("The encrypted value has no key id");
        }
        String id = stored.substring(PREFIX.length(), end);
        DataKey key = keys.decryptionKey(id).orElseThrow(() -> new PayloadShreddedException(id));
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(stored.substring(end + 1));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("The encrypted value isn't Base64: " + e.getMessage(), e);
        }
        if (bytes.length < NONCE_BYTES + TAG_BITS / 8) {
            throw new IllegalArgumentException("The encrypted value is too short");
        }
        try {
            Cipher cipher = Cipher.getInstance(CIPHER);
            cipher.init(Cipher.DECRYPT_MODE, key.key(), new GCMParameterSpec(TAG_BITS, bytes, 0, NONCE_BYTES));
            cipher.updateAAD(stored.substring(0, end + 1).getBytes(StandardCharsets.US_ASCII));
            return new String(cipher.doFinal(bytes, NONCE_BYTES, bytes.length - NONCE_BYTES), StandardCharsets.UTF_8);
        } catch (AEADBadTagException e) {
            throw new IllegalArgumentException("The value doesn't decrypt with key " + id + ": it was changed, or the key isn't the one it was encrypted with", e);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Could not decrypt with key " + id + ": " + e.getMessage(), e);
        }
    }

    private @Nullable String subject(Object value) {
        return subjects.subject(PayloadContext.current().orElse(null), value);
    }

    @Override
    public String toString() {
        return "PayloadEncryption[" + keys + "]";
    }

    /** Encrypts what the delegate writes. */
    private final class Encrypting<T> implements PayloadCodec<T> {

        private final PayloadCodec<T> delegate;

        Encrypting(PayloadCodec<T> delegate) {
            this.delegate = delegate;
        }

        @Override
        public String encode(T payload) {
            return seal(delegate.encode(payload), keys.encryptionKey(subject(payload)));
        }

        @Override
        public T decode(String data) {
            return delegate.decode(plaintext(data));
        }

        @Override
        public T decode(String data, @Nullable String payloadType) {
            return delegate.decode(plaintext(data), payloadType);
        }

        private String plaintext(String data) {
            if (isEncrypted(data)) {
                return open(data);
            }
            if (acceptPlaintext) {
                return data;
            }
            throw new IllegalArgumentException("The value isn't encrypted, and this codec only reads encrypted values"
                + " (PayloadEncryption.Builder.acceptPlaintext reads values from before encryption)");
        }

        /** Encrypts an operator's text, for the subject of the value it decodes to; encrypted text stays as it is. */
        @Override
        public String encodeText(String text) {
            if (isEncrypted(text)) {
                return text;
            }
            String plaintext = delegate.encodeText(text);
            T value;
            try {
                value = delegate.decode(plaintext);
            } catch (RuntimeException e) {
                throw new IllegalArgumentException("The text doesn't decode: " + Objects.requireNonNullElse(e.getMessage(), e.toString()), e);
            }
            return seal(plaintext, keys.encryptionKey(subject(value)));
        }

        @Override
        public @Nullable String type() {
            return delegate.type();
        }

        @Override
        public String toString() {
            return "Encrypting[" + delegate + "]";
        }
    }

    /** How values are encrypted. */
    public static final class Builder {

        private final KeyProvider keys;
        private SubjectResolver subjects = SubjectResolver.none();
        private boolean acceptPlaintext;

        private Builder(KeyProvider keys) {
            this.keys = Objects.requireNonNull(keys, "keys");
        }

        /** Whose data each value is, for keys per subject; none by default. */
        public Builder subject(SubjectResolver subjects) {
            this.subjects = Objects.requireNonNull(subjects, "subjects");
            return this;
        }

        /**
         * Whether decoding reads values that aren't encrypted as they are: on while values stored
         * before encryption was turned on may still be read, such as tasks queued then. Off by
         * default: a value that isn't encrypted fails to decode, so a task with one is a dead letter.
         */
        public Builder acceptPlaintext(boolean accept) {
            this.acceptPlaintext = accept;
            return this;
        }

        /** The encryption. */
        public PayloadEncryption build() {
            return new PayloadEncryption(this);
        }
    }
}
