package io.github.khopland.pgtasks.recurring;

import java.sql.SQLException;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * The schedules, in the extension's data, shared by every node: the same on every store, with no
 * table of their own. Each schedule has two entries, so marking it as seen never collides with
 * firing it:
 * <ul>
 *   <li>{@code schedule/<topic>/<name>}: its cron, zone, next run and last run, a line each;</li>
 *   <li>{@code seen/<topic>/<name>}: when a node last declared it.</li>
 * </ul>
 * A run fires once across the cluster because moving a schedule on is a write at the version it
 * was read at, before its task is pushed: of two nodes that find it due, the second one's write
 * waits for the first's commit, finds the version moved on, and pushes nothing.
 */
final class StoredSchedules {

    private static final String SCHEDULE = "schedule/";
    private static final String SEEN = "seen/";

    /** A schedule's key: its topic's name, which has no slash, and its own name. */
    record Key(String topic, String name) {

        Key {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(name, "name");
        }

        String path() {
            return topic + "/" + name;
        }

        static @Nullable Key of(String path) {
            int slash = path.indexOf('/');
            return slash < 1 || slash == path.length() - 1 ? null : new Key(path.substring(0, slash), path.substring(slash + 1));
        }
    }

    /** A schedule as a node declares it; the cron is read in {@code zone}. */
    record Declaration(Key key, String cron, String zone, Instant nextRunAt) {
    }

    /**
     * A stored schedule: the cron and zone the node that declared it last gave.
     *
     * @param seenAt  when a node last declared it, or null if none has since this was written
     * @param version of its entry, for {@link #fired}
     */
    record Row(Key key, String cron, String zone, Instant nextRunAt, @Nullable Instant lastRunAt, @Nullable Instant seenAt, long version) {
    }

    private final ExtensionData data;
    private final InstantSource clock;

    StoredSchedules(ExtensionData data, InstantSource clock) {
        this.data = data;
        this.clock = clock;
    }

    /**
     * Records that this node declares these schedules: a new one is added with its
     * {@code nextRunAt}, one whose cron or zone changed takes the given {@code nextRunAt}, and an
     * unchanged one keeps its own. Each is marked as seen now.
     */
    void declare(StoreTransaction transaction, List<Declaration> schedules) throws SQLException {
        for (Declaration declared : schedules) {
            Optional<ExtensionEntry> stored = data.get(transaction, SCHEDULE + declared.key().path());
            if (stored.isPresent() && same(decode(declared.key(), stored.get().value(), null, 0), declared)) {
                // Unchanged: no write, so a node firing it meanwhile isn't made to try again.
                continue;
            }
            data.update(transaction, SCHEDULE + declared.key().path(), value -> {
                Row now = value == null ? null : decode(declared.key(), value, null, 0);
                if (now != null && same(now, declared)) {
                    return value;
                }
                return encode(declared.cron(), declared.zone(), declared.nextRunAt(), now == null ? null : now.lastRunAt());
            });
        }
        seen(transaction, schedules.stream().map(Declaration::key).toList());
    }

    private static boolean same(Row stored, Declaration declared) {
        return stored.cron().equals(declared.cron()) && stored.zone().equals(declared.zone());
    }

    /** Marks these schedules as seen now, so they aren't forgotten while a node declares them. */
    void seen(StoreTransaction transaction, Collection<Key> keys) throws SQLException {
        String now = clock.instant().toString();
        for (Key key : keys) {
            data.put(transaction, SEEN + key.path(), now);
        }
    }

    /** The schedules among these whose run has come by the store's clock, earliest first, at most {@code limit}. */
    List<Row> due(StoreTransaction transaction, Set<Key> keys, int limit) throws SQLException {
        Instant now = clock.instant();
        return rows(transaction, false).stream()
            .filter(row -> keys.contains(row.key()) && !row.nextRunAt().isAfter(now))
            .sorted(Comparator.comparing(Row::nextRunAt))
            .limit(limit)
            .toList();
    }

    /**
     * Moves a schedule on to its next run, recording when it fired (a null {@code firedAt} keeps
     * the last), if nobody moved it on since it was read.
     *
     * @return false if another node moved it on first, and so fired this run
     */
    boolean fired(StoreTransaction transaction, Row row, @Nullable Instant firedAt, Instant nextRunAt) throws SQLException {
        String value = encode(row.cron(), row.zone(), nextRunAt, firedAt != null ? firedAt : row.lastRunAt());
        return data.putIf(transaction, SCHEDULE + row.key().path(), row.version(), value).isPresent();
    }

    /** Makes a schedule's next run due now. @return false if it isn't stored */
    boolean dueNow(StoreTransaction transaction, Key key) throws SQLException {
        Instant now = clock.instant();
        Optional<ExtensionEntry> moved = data.update(transaction, SCHEDULE + key.path(), value -> {
            if (value == null) {
                return null;
            }
            Row row = decode(key, value, null, 0);
            return encode(row.cron(), row.zone(), now, row.lastRunAt());
        });
        return moved.isPresent();
    }

    /** Deletes the schedules no node has seen since {@code before}; returns how many. */
    int forget(StoreTransaction transaction, Instant before) throws SQLException {
        int forgotten = 0;
        for (Row row : rows(transaction, true)) {
            Instant seenAt = row.seenAt();
            if (seenAt == null || seenAt.isBefore(before)) {
                data.delete(transaction, SCHEDULE + row.key().path());
                data.delete(transaction, SEEN + row.key().path());
                forgotten++;
            }
        }
        return forgotten;
    }

    /** Every stored schedule, by topic and name. */
    List<Row> list(StoreTransaction transaction) throws SQLException {
        return rows(transaction, true);
    }

    /** The stored schedules, with when each was last seen if asked for: one read each. */
    private List<Row> rows(StoreTransaction transaction, boolean withSeen) throws SQLException {
        Map<String, Instant> seen = new HashMap<>();
        if (withSeen) {
            for (ExtensionEntry entry : data.list(transaction, SEEN)) {
                seen.put(entry.key().substring(SEEN.length()), Instant.parse(entry.value()));
            }
        }
        List<Row> rows = new ArrayList<>();
        for (ExtensionEntry entry : data.list(transaction, SCHEDULE)) {
            String path = entry.key().substring(SCHEDULE.length());
            Key key = Key.of(path);
            if (key != null) {
                rows.add(decode(key, entry.value(), seen.get(path), entry.version()));
            }
        }
        return rows;
    }

    private static String encode(String cron, String zone, Instant nextRunAt, @Nullable Instant lastRunAt) {
        return cron + "\n" + zone + "\n" + nextRunAt + "\n" + (lastRunAt == null ? "" : lastRunAt);
    }

    private static Row decode(Key key, String value, @Nullable Instant seenAt, long version) {
        String[] lines = value.split("\n", -1);
        if (lines.length != 4) {
            throw new IllegalStateException("Recurring task " + key.path() + " is stored as something else: " + value);
        }
        return new Row(key, lines[0], lines[1], Instant.parse(lines[2]), lines[3].isEmpty() ? null : Instant.parse(lines[3]), seenAt, version);
    }
}
