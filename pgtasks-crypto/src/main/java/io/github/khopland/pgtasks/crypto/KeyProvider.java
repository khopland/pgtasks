package io.github.khopland.pgtasks.crypto;

import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Where {@link PayloadEncryption} gets its keys: the one to encrypt a value with now, and any
 * one by its id to decrypt with. {@link KeyRing} keeps them in memory; implement this to keep them
 * where they belong in production, such as a table of keys wrapped by a key-management service, or
 * a secrets vault. pgtasks depends on no such service.
 *
 * <p><b>Rotation:</b> a provider returns a new key from {@link #encryptionKey} and keeps finding the
 * old ones by id. Values encrypted before stay readable while their key exists.
 *
 * <p><b>Crypto-shredding:</b> a provider that keeps a key per subject (a customer, a tenant, a
 * taxpayer) deletes the subject's keys to erase the subject's values everywhere they are stored, in
 * the task table, its history and dead letters, and a workflow's journal, without finding them:
 * {@link #decryptionKey} returns empty for a deleted key, and the values are shredded. Backups too,
 * as long as the keys aren't in the same backup.
 *
 * <p>Both methods are called for every value encoded or decoded, from many threads: keep them fast
 * (cache) and thread-safe. A provider that caches must forget a deleted key on every node.
 */
public interface KeyProvider {

    /**
     * The key to encrypt a new value with: the subject's current key, or for a null subject, the
     * key for values that belong to no subject.
     *
     * @throws IllegalStateException if the provider has no key to give
     */
    DataKey encryptionKey(@Nullable String subject);

    /** The key with this id, or empty if there is none: it was deleted, and what it encrypted is shredded. */
    Optional<DataKey> decryptionKey(String id);
}
