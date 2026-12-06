package io.github.khopland.pgtasks.test.tck;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** TCK: the entries extensions keep in the store, by extension and key. */
public abstract class ExtensionDataTck extends StoreTck {

    private TaskStore store() {
        return fixture().store();
    }

    private Optional<ExtensionEntry> put(String extension, String key, String value, Long version) throws SQLException {
        return fixture().inTransaction(transaction -> store().putExtensionEntry(transaction, extension, key, value, version));
    }

    private Optional<ExtensionEntry> put(String extension, String key, String value, @Nullable Long version, @Nullable Duration ttl) throws SQLException {
        return fixture().inTransaction(transaction -> store().putExtensionEntry(transaction, extension, key, value, version, ttl));
    }

    private ExtensionEntry put(String extension, String key, String value) throws SQLException {
        return fixture().inTransaction(transaction -> store().putExtensionEntry(transaction, extension, key, value, null)).orElseThrow();
    }

    private Optional<ExtensionEntry> get(String extension, String key) throws SQLException {
        return fixture().inTransaction(transaction -> store().extensionEntry(transaction, extension, key));
    }

    private Optional<ExtensionEntry> getForUpdate(String extension, String key) throws SQLException {
        return fixture().inTransaction(transaction -> store().extensionEntryForUpdate(transaction, extension, key));
    }

    private boolean delete(String extension, String key, @Nullable Long version) throws SQLException {
        Boolean deleted = fixture().inTransaction(transaction -> store().deleteExtensionEntry(transaction, extension, key, version));
        return deleted;
    }

    private int purgeExpired(int limit) throws SQLException {
        Integer purged = fixture().inTransaction(transaction -> store().purgeExpiredExtensionData(transaction, limit));
        return purged;
    }

    private List<String> keys(String extension, String prefix, @Nullable String after, int limit) throws SQLException {
        return fixture().inTransaction(transaction -> store().extensionEntries(transaction, extension, prefix, after, limit))
            .stream().map(ExtensionEntry::key).toList();
    }

    @Test
    void an_entry_is_written_read_and_versioned() throws Exception {
        ExtensionEntry first = put("pause", "orders", "paused");
        assertThat(first.key()).isEqualTo("orders");
        assertThat(first.value()).isEqualTo("paused");
        assertThat(first.version()).isPositive();
        assertThat(first.updatedAt()).isNotNull();
        assertThat(first.expiresAt()).isNull();
        assertThat(get("pause", "orders")).contains(first);
        assertThat(getForUpdate("pause", "orders")).contains(first);

        fixture().advance(Duration.ofMinutes(1));
        ExtensionEntry second = put("pause", "orders", "paused again");
        assertThat(second.version()).isGreaterThan(first.version());
        assertThat(second.updatedAt()).isAfter(first.updatedAt());
        assertThat(get("pause", "orders").map(ExtensionEntry::value)).contains("paused again");

        assertThat(get("pause", "payments")).isEmpty();
        assertThat(getForUpdate("pause", "payments")).isEmpty();
        assertThat(get("other", "orders")).as("each extension has keys of its own").isEmpty();
    }

    @Test
    void a_write_at_a_version_succeeds_only_at_that_version() throws SQLException {
        long first = put("quota", "north", "1", 0L).orElseThrow(() -> new AssertionError("absent, so version 0 matches")).version();
        assertThat(put("quota", "north", "1", 0L)).as("present now").isEmpty();
        assertThat(put("quota", "north", "2", first)).map(ExtensionEntry::value).contains("2");
        assertThat(put("quota", "north", "3", first)).as("someone wrote in between").isEmpty();
        assertThat(put("quota", "south", "1", first)).as("absent, not at that version").isEmpty();
        assertThat(get("quota", "north").map(ExtensionEntry::value)).contains("2");
    }

    @Test
    void an_entry_is_deleted_at_any_version_or_only_at_one() throws SQLException {
        ExtensionEntry first = put("quota", "north", "1");
        ExtensionEntry second = put("quota", "north", "2");
        assertThat(delete("quota", "north", first.version())).isFalse();
        assertThat(delete("quota", "north", second.version())).isTrue();
        assertThat(get("quota", "north")).isEmpty();

        put("quota", "north", "again");
        assertThat(get("quota", "north").map(ExtensionEntry::version)).as("a new entry never gets back a version it had")
            .hasValueSatisfying(version -> assertThat(version).isGreaterThan(second.version()));
        assertThat(delete("quota", "north", null)).isTrue();
        assertThat(delete("quota", "north", null)).isFalse();
    }

    @Test
    void a_write_at_a_version_read_before_a_delete_never_matches_the_entry_written_after_it() throws SQLException {
        ExtensionEntry read = put("breaker", "open:orders", "opened at 10:00");
        assertThat(delete("breaker", "open:orders", null)).isTrue();
        ExtensionEntry reopened = put("breaker", "open:orders", "opened at 10:05");

        assertThat(reopened.version()).isNotEqualTo(read.version());
        assertThat(put("breaker", "open:orders", "opened at 10:00, probing", read.version())).as("written at what was read before the delete").isEmpty();
        assertThat(delete("breaker", "open:orders", read.version())).isFalse();
        assertThat(get("breaker", "open:orders")).contains(reopened);
    }

    @Test
    void entries_are_listed_by_prefix_in_key_order_a_page_at_a_time() throws SQLException {
        for (String key : List.of("schedule/b", "schedule/a", "schedule/c", "schedules", "other/a", "schedule_x", "schedule/😀", "schedule/�")) {
            put("recurring", key, key);
        }
        put("elsewhere", "schedule/a", "not this extension's");

        assertThat(keys("recurring", "schedule/", null, 10)).as("by code point: U+FFFD before U+1F600")
            .containsExactly("schedule/a", "schedule/b", "schedule/c", "schedule/�", "schedule/😀");
        assertThat(keys("recurring", "schedule/", null, 2)).containsExactly("schedule/a", "schedule/b");
        assertThat(keys("recurring", "schedule/", "schedule/b", 2)).containsExactly("schedule/c", "schedule/�");
        assertThat(keys("recurring", "schedule_", null, 10)).as("an underscore in the prefix is just an underscore").containsExactly("schedule_x");
        assertThat(keys("recurring", "", null, 100)).hasSize(8);
        assertThat(keys("recurring", "schedule/", "other", 10)).as("after a key before the prefix").hasSize(5);
        assertThat(keys("recurring", "nothing/", null, 10)).isEmpty();
    }

    @Test
    void writes_roll_back_with_their_transaction_and_savepoint() throws SQLException {
        put("pause", "kept", "before");
        try (StoreTransaction transaction = store().begin()) {
            store().putExtensionEntry(transaction, "pause", "kept", "changed", null);
            store().putExtensionEntry(transaction, "pause", "added", "new", null);
            store().deleteExtensionEntry(transaction, "pause", "kept", null);
            transaction.rollback();
        }
        assertThat(get("pause", "kept").map(ExtensionEntry::value)).contains("before");
        assertThat(get("pause", "added")).isEmpty();

        fixture().inTransaction(transaction -> {
            store().putExtensionEntry(transaction, "pause", "first", "kept", null);
            StoreTransaction.Savepoint savepoint = transaction.savepoint();
            store().putExtensionEntry(transaction, "pause", "second", "undone", null);
            savepoint.rollback();
            return null;
        });
        assertThat(get("pause", "first")).isPresent();
        assertThat(get("pause", "second")).isEmpty();
    }

    @Test
    void entries_with_ttl_expire_can_be_recreated_and_are_purged_in_batches() throws Exception {
        assertThatThrownBy(() -> put("ttl", "bad", "v", null, Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> put("ttl", "bad", "v", null, Duration.ofSeconds(-5)))
            .isInstanceOf(IllegalArgumentException.class);

        ExtensionEntry permanent = put("ttl", "permanent", "keep");
        ExtensionEntry shortA = put("ttl", "short-a", "1", 0L, Duration.ofMinutes(5)).orElseThrow();
        ExtensionEntry shortB = put("ttl", "short-b", "1", 0L, Duration.ofMinutes(5)).orElseThrow();
        ExtensionEntry longer = put("ttl", "longer", "1", 0L, Duration.ofHours(1)).orElseThrow();

        assertThat(permanent.expiresAt()).isNull();
        assertThat(shortA.expiresAt()).isNotNull().isAfter(shortA.updatedAt());
        assertThat(get("ttl", "short-a")).contains(shortA);
        assertThat(getForUpdate("ttl", "short-a")).contains(shortA);
        assertThat(keys("ttl", "", null, 10)).containsExactly("longer", "permanent", "short-a", "short-b");
        assertThat(purgeExpired(10)).isZero();

        fixture().advance(Duration.ofMinutes(6));

        // Expired rows disappear from reads, lists, CAS updates, and deletes immediately even before purge runs.
        assertThat(get("ttl", "short-a")).isEmpty();
        assertThat(getForUpdate("ttl", "short-a")).isEmpty();
        assertThat(keys("ttl", "", null, 10)).containsExactly("longer", "permanent");
        assertThat(put("ttl", "short-a", "stale-cas", shortA.version(), Duration.ofMinutes(5))).isEmpty();
        assertThat(delete("ttl", "short-a", shortA.version())).isFalse();
        assertThat(delete("ttl", "short-a", null)).isFalse();

        // Inserting with version 0 replaces an expired row atomically, at a version it never had.
        ExtensionEntry recreated = put("ttl", "short-a", "fresh", 0L, Duration.ofMinutes(30)).orElseThrow();
        assertThat(recreated.version()).isGreaterThan(shortA.version());
        assertThat(put("ttl", "short-a", "stale-cas", shortA.version(), Duration.ofMinutes(5))).as("a write at the expired entry's version").isEmpty();
        assertThat(recreated.value()).isEqualTo("fresh");
        assertThat(get("ttl", "short-a")).contains(recreated);

        // Purging sweeps remaining expired entries in bounded batches without touching live or permanent entries.
        put("ttl", "short-c", "1", 0L, Duration.ofMinutes(1));
        fixture().advance(Duration.ofMinutes(2));
        assertThat(purgeExpired(1)).isEqualTo(1);
        assertThat(purgeExpired(10)).isEqualTo(1);
        assertThat(purgeExpired(10)).isZero();
        assertThat(get("ttl", "permanent")).isPresent();
        assertThat(get("ttl", "longer")).isPresent();
        assertThat(get("ttl", "short-a")).isPresent();
        assertThat(longer.expiresAt()).isNotNull();
        assertThat(shortB.expiresAt()).isNotNull();
    }
}
