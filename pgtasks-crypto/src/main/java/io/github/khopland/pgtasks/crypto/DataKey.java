package io.github.khopland.pgtasks.crypto;

import java.util.Objects;
import java.util.regex.Pattern;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

/**
 * An AES key and the id it is stored under. The id is written in front of every value encrypted
 * with the key, so it is in the database in clear: make it opaque (a version, or a random name),
 * never the subject itself when that is personal data, such as an e-mail address.
 *
 * @param id  1 to 100 letters, digits, {@code .}, {@code _} or {@code -}
 * @param key an AES key of 128, 192 or 256 bits
 */
public record DataKey(String id, SecretKey key) {

    private static final Pattern ID = Pattern.compile("[A-Za-z0-9._-]{1,100}");

    /** Checks the id and the key. */
    public DataKey {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(key, "key");
        if (!ID.matcher(id).matches()) {
            throw new IllegalArgumentException("A key id is 1 to 100 letters, digits, '.', '_' or '-', not '" + id + "'");
        }
        if (!"AES".equalsIgnoreCase(key.getAlgorithm())) {
            throw new IllegalArgumentException("Key " + id + " is a " + key.getAlgorithm() + " key; an AES key is needed");
        }
        byte[] encoded = key.getEncoded();
        if (encoded == null || (encoded.length != 16 && encoded.length != 24 && encoded.length != 32)) {
            throw new IllegalArgumentException("Key " + id + " isn't 128, 192 or 256 bits long");
        }
    }

    /** A key from its raw bytes: 16, 24 or 32 of them. */
    public static DataKey of(String id, byte[] key) {
        return new DataKey(id, new SecretKeySpec(Objects.requireNonNull(key, "key").clone(), "AES"));
    }

    /** Never shows the key. */
    @Override
    public String toString() {
        return "DataKey[" + id + "]";
    }
}
