package io.github.khopland.pgtasks.engine.extension;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;

import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * Values an extension keeps in the engine's store, by key: what it knows that must outlast a
 * restart or be the same on every node, such as recurring schedules or a quota's counts. The same
 * on every store, so an extension that keeps its state here needs no table, migration or code per
 * store of its own. From {@link ExtensionContext#data()}.
 *
 * <p>Entries are kept under the extension's {@linkplain Extension#name() name}: every engine on the
 * store, every node and every application on the same database shares them. Because {@code name()}
 * is the permanent primary-key namespace for these rows, extensions that persist data here should
 * override {@link Extension#name()} with an explicit, stable identifier and never change it once
 * data has been stored. Each call runs in a
 * transaction the extension holds, such as one from {@link ExtensionContext#transact} or the one
 * a {@link PushHook} or {@link CompletionHook} is given, so the writes commit or roll back with
 * everything else in it.
 *
 * <p>A key is up to {@value ExtensionEntry#MAX_KEY} characters, a value up to
 * {@value ExtensionEntry#MAX_VALUE} characters of text the extension encodes as it likes: a
 * number, JSON, or fields of its own. Meant for a modest number of entries, thousands rather than
 * millions: {@link #list} reads all those it matches. Entries may carry an optional time-to-live
 * (TTL); expired entries are invisible to reads and swept automatically by housekeeping. Once a
 * write commits, the extension's {@linkplain ExtensionContext#onDataChange reloads} on every node
 * are told its key.
 *
 * <p>The engine implements this interface; don't.
 */
public interface ExtensionData {

    /** The entry of this key, if there is one that has not expired. */
    Optional<ExtensionEntry> get(StoreTransaction transaction, String key) throws SQLException;

    /**
     * Locks and returns the entry of this key for the duration of {@code transaction}
     * ({@code SELECT ... FOR UPDATE} on Postgres), so concurrent transactions updating a hot key
     * serialize cleanly without compare-and-set retry storms. Returns empty if absent or expired
     * (still locking an expired row if present so concurrent recreations serialize).
     */
    Optional<ExtensionEntry> getForUpdate(StoreTransaction transaction, String key) throws SQLException;

    /** The non-expired entries whose keys start with the prefix, taken literally, in key order by code point; {@code ""} for all. */
    List<ExtensionEntry> list(StoreTransaction transaction, String prefix) throws SQLException;

    /** Writes a permanent (no expiry) value, whatever was there. */
    ExtensionEntry put(StoreTransaction transaction, String key, String value) throws SQLException;

    /** Writes the value with a positive {@code ttl} from the store's clock, whatever was there. */
    ExtensionEntry put(StoreTransaction transaction, String key, String value, Duration ttl) throws SQLException;

    /**
     * Writes a permanent (no expiry) value only if the entry is at this version, 0 for an entry
     * that doesn't exist yet (or has expired): for a change worked out from what was read, which
     * mustn't overwrite a write another node made in between. Empty if the entry wasn't at that
     * version; read it again and retry, or use {@link #update}.
     */
    Optional<ExtensionEntry> putIf(StoreTransaction transaction, String key, long version, String value) throws SQLException;

    /**
     * Writes the value with a positive {@code ttl} from the store's clock only if the entry is at
     * this version, 0 for an entry that doesn't exist yet (or has expired).
     */
    Optional<ExtensionEntry> putIf(StoreTransaction transaction, String key, long version, String value, Duration ttl) throws SQLException;

    /**
     * Locks the entry ({@link #getForUpdate}), works out its new value from its value now (null if
     * absent or expired), and writes it permanently (no expiry), retrying only if another node
     * raced to insert a previously absent key. A change that returns null deletes the entry.
     *
     * @return the entry as written, or empty if the change deleted it or there was none to delete
     */
    Optional<ExtensionEntry> update(StoreTransaction transaction, String key, UnaryOperator<@Nullable String> change) throws SQLException;

    /**
     * Locks the entry ({@link #getForUpdate}), works out its new value from its value now (null if
     * absent or expired), and writes it with a positive {@code ttl} from the store's clock. A
     * change that returns null deletes the entry.
     *
     * @return the entry as written, or empty if the change deleted it or there was none to delete
     */
    Optional<ExtensionEntry> update(StoreTransaction transaction, String key, Duration ttl, UnaryOperator<@Nullable String> change)
        throws SQLException;

    /** Deletes the non-expired entry. @return whether there was one */
    boolean delete(StoreTransaction transaction, String key) throws SQLException;

    /** Deletes the non-expired entry only if it is at this version. @return whether it did */
    boolean deleteIf(StoreTransaction transaction, String key, long version) throws SQLException;
}
