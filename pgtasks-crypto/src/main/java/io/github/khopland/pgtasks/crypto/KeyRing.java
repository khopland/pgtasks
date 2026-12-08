package io.github.khopland.pgtasks.crypto;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import org.jspecify.annotations.Nullable;

/**
 * Keys in memory: shared keys for values without a subject, one current and the older ones kept
 * for reading, and keys per subject, made on a subject's first value. For tests, and for an
 * application that loads its shared keys from its configuration ({@link #add(String, String)}).
 *
 * <p>Keys made here live only as long as the ring: a subject's key made in one process is gone
 * when it stops, and so are the values encrypted with it. An application whose values outlive the
 * process keeps subject keys in a {@link KeyProvider} of its own, backed by a table or a vault.
 *
 * <pre>{@code
 * KeyRing keys = KeyRing.create().add("2026-12", base64Key).use("2026-12");
 * keys.rotate();                 // a new shared key encrypts; "2026-12" still decrypts
 * keys.shred("customer-42");     // every value of customer-42 is unreadable now
 * }</pre>
 *
 * <p>Thread-safe.
 */
public final class KeyRing implements KeyProvider {

    private final SecureRandom random = new SecureRandom();
    private final Map<String, DataKey> keys = new ConcurrentHashMap<>();
    /** The subject of each subject key, by key id. */
    private final Map<String, String> subjects = new ConcurrentHashMap<>();
    /** The current key of each subject, by subject. */
    private final Map<String, String> current = new ConcurrentHashMap<>();
    private volatile @Nullable String shared;

    private KeyRing() {
    }

    /** A ring with no keys: add shared ones, or use subject keys only. */
    public static KeyRing create() {
        return new KeyRing();
    }

    /** A ring with a new random shared key, for tests. */
    public static KeyRing generate() {
        KeyRing ring = new KeyRing();
        ring.rotate();
        return ring;
    }

    /** Adds a shared key; the first one added is the current one until {@link #use} picks another. */
    public synchronized KeyRing add(DataKey key) {
        Objects.requireNonNull(key, "key");
        if (keys.putIfAbsent(key.id(), key) != null) {
            throw new IllegalArgumentException("There is a key " + key.id() + " already");
        }
        if (shared == null) {
            shared = key.id();
        }
        return this;
    }

    /** Adds a shared key from its bytes in Base64, as an application's configuration holds them. */
    public KeyRing add(String id, String base64) {
        return add(DataKey.of(id, Base64.getDecoder().decode(Objects.requireNonNull(base64, "base64").strip())));
    }

    /** Encrypts values without a subject with this shared key from now on. */
    public synchronized KeyRing use(String id) {
        Objects.requireNonNull(id, "id");
        if (!keys.containsKey(id) || subjects.containsKey(id)) {
            throw new IllegalArgumentException("There is no shared key " + id);
        }
        shared = id;
        return this;
    }

    /** Makes a new random shared key the current one; the others still decrypt. @return its id */
    public synchronized String rotate() {
        DataKey key = newKey("k-");
        keys.put(key.id(), key);
        shared = key.id();
        return key.id();
    }

    /** Makes a new random key the subject's current one; its others still decrypt. @return its id */
    public synchronized String rotate(String subject) {
        Objects.requireNonNull(subject, "subject");
        DataKey key = newKey("s-");
        keys.put(key.id(), key);
        subjects.put(key.id(), subject);
        current.put(subject, key.id());
        return key.id();
    }

    /**
     * Deletes every key of the subject: every value encrypted for it is unreadable from now on,
     * wherever it is stored. A later value of the subject gets a new key.
     *
     * @return how many keys were deleted
     */
    public synchronized int shred(String subject) {
        Objects.requireNonNull(subject, "subject");
        List<String> ids = new ArrayList<>();
        subjects.forEach((id, owner) -> {
            if (owner.equals(subject)) {
                ids.add(id);
            }
        });
        ids.forEach(this::forget);
        current.remove(subject);
        return ids.size();
    }

    /**
     * Deletes one key, shared or a subject's: what it encrypted is unreadable from now on. Deleting
     * the current shared key leaves none, until another is {@linkplain #use used} or made.
     *
     * @return whether there was such a key
     */
    public synchronized boolean delete(String id) {
        Objects.requireNonNull(id, "id");
        if (!keys.containsKey(id)) {
            return false;
        }
        String subject = subjects.get(id);
        forget(id);
        if (subject != null) {
            current.remove(subject, id);
        } else if (id.equals(shared)) {
            shared = null;
        }
        return true;
    }

    private void forget(String id) {
        keys.remove(id);
        subjects.remove(id);
    }

    /** The id of the key that encrypts the subject's next value, or with null, values without one; empty if there is none yet. */
    public Optional<String> currentKeyId(@Nullable String subject) {
        return Optional.ofNullable(subject == null ? shared : current.get(subject));
    }

    /** The ids of every key, in order. */
    public Set<String> keyIds() {
        return new TreeSet<>(keys.keySet());
    }

    @Override
    public DataKey encryptionKey(@Nullable String subject) {
        if (subject == null) {
            String id = shared;
            DataKey key = id == null ? null : keys.get(id);
            if (key == null) {
                throw new IllegalStateException("The key ring has no shared key for values without a subject: add one, or rotate()");
            }
            return key;
        }
        String id = current.get(subject);
        DataKey key = id == null ? null : keys.get(id);
        if (key != null) {
            return key;
        }
        synchronized (this) {
            String again = current.get(subject);
            DataKey made = again == null ? null : keys.get(again);
            return made != null ? made : Objects.requireNonNull(keys.get(rotate(subject)));
        }
    }

    @Override
    public Optional<DataKey> decryptionKey(String id) {
        return Optional.ofNullable(keys.get(Objects.requireNonNull(id, "id")));
    }

    private DataKey newKey(String prefix) {
        byte[] bytes = new byte[32];
        random.nextBytes(bytes);
        byte[] name = new byte[8];
        String id;
        do {
            random.nextBytes(name);
            id = prefix + HexFormat.of().formatHex(name);
        } while (keys.containsKey(id));
        return DataKey.of(id, bytes);
    }

    @Override
    public String toString() {
        return "KeyRing[" + keys.size() + " keys]";
    }
}
