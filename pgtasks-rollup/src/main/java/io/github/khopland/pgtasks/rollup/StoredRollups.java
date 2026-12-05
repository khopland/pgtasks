package io.github.khopland.pgtasks.rollup;

import java.sql.SQLException;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * Daily rollup buckets in the extension's data, the same on every store with no table of its own:
 * <ul>
 *   <li>{@code shard/<yyyy-MM-dd>/<topic>/<shardId>}: one node's uncompacted counts for a day and
 *       topic, updated inside each batch's completion transaction with zero cross-node row lock
 *       contention;</li>
 *   <li>{@code day/<yyyy-MM-dd>/<topic>}: the single canonical row for a closed day and topic,
 *       folded from all node shards by the leader compaction job.</li>
 * </ul>
 * Each value encodes the six counts as comma-separated non-negative longs.
 */
final class StoredRollups {

    static final String SHARD_PREFIX = "shard/";
    static final String DAY_PREFIX = "day/";

    /** A day and topic pair, ordered chronologically and then by topic name. */
    record DayTopic(LocalDate day, String topic) implements Comparable<DayTopic> {

        DayTopic {
            Objects.requireNonNull(day, "day");
            Objects.requireNonNull(topic, "topic");
        }

        @Override
        public int compareTo(DayTopic other) {
            int byDay = day.compareTo(other.day);
            return byDay != 0 ? byDay : topic.compareTo(other.topic);
        }
    }

    /** A node shard's parsed key. */
    record ShardKey(LocalDate day, String topic, String shardId) {
    }

    private final ExtensionData data;

    StoredRollups(ExtensionData data) {
        this.data = Objects.requireNonNull(data, "data");
    }

    /**
     * Atomically adds {@code delta} to this node's shard for {@code day} and {@code topic}, inside
     * the caller's transaction so counts commit or roll back with the batch completion.
     */
    void addToShard(StoreTransaction transaction, LocalDate day, String topic, String shardId, Counts delta) throws SQLException {
        if (delta.isEmpty()) {
            return;
        }
        String key = shardKey(day, topic, shardId);
        data.update(transaction, key, existing -> encode((existing == null ? Counts.ZERO : decode(key, existing)).plus(delta)));
    }

    /**
     * Aggregated daily counts across both compacted {@code day/} rows and uncompacted {@code shard/}
     * rows within {@code [from, to]} inclusive, optionally limited to one topic.
     */
    List<DailyCounts> daily(StoreTransaction transaction, @Nullable String topicFilter, LocalDate from, LocalDate to) throws SQLException {
        TreeMap<DayTopic, Counts> totals = new TreeMap<>();
        if (topicFilter != null && from.equals(to)) {
            Optional<ExtensionEntry> compacted = data.get(transaction, dayKey(from, topicFilter));
            if (compacted.isPresent()) {
                ExtensionEntry entry = compacted.get();
                totals.merge(new DayTopic(from, topicFilter), decode(entry.key(), entry.value()), Counts::plus);
            }
            String prefix = SHARD_PREFIX + from + "/" + topicFilter + "/";
            for (ExtensionEntry entry : data.list(transaction, prefix)) {
                ShardKey key = parseShardKey(entry.key());
                if (key != null && key.day().equals(from) && key.topic().equals(topicFilter)) {
                    totals.merge(new DayTopic(key.day(), key.topic()), decode(entry.key(), entry.value()), Counts::plus);
                }
            }
        } else {
            String prefix = datePrefix(from, to);
            for (ExtensionEntry entry : data.list(transaction, DAY_PREFIX + prefix)) {
                DayTopic key = parseDayKey(entry.key());
                if (key != null && inRange(key.day(), from, to) && (topicFilter == null || topicFilter.equals(key.topic()))) {
                    totals.merge(key, decode(entry.key(), entry.value()), Counts::plus);
                }
            }
            for (ExtensionEntry entry : data.list(transaction, SHARD_PREFIX + prefix)) {
                ShardKey key = parseShardKey(entry.key());
                if (key != null && inRange(key.day(), from, to) && (topicFilter == null || topicFilter.equals(key.topic()))) {
                    totals.merge(new DayTopic(key.day(), key.topic()), decode(entry.key(), entry.value()), Counts::plus);
                }
            }
        }
        List<DailyCounts> result = new ArrayList<>(totals.size());
        totals.forEach((key, counts) -> {
            if (!counts.isEmpty()) {
                result.add(new DailyCounts(key.day(), key.topic(), counts));
            }
        });
        return List.copyOf(result);
    }

    /**
     * All uncompacted shard entries whose day is strictly before {@code today}, grouped by
     * {@code (day, topic)} in chronological order.
     */
    Map<DayTopic, List<ExtensionEntry>> closedShards(StoreTransaction transaction, LocalDate today) throws SQLException {
        Map<DayTopic, List<ExtensionEntry>> grouped = new TreeMap<>();
        for (ExtensionEntry entry : data.list(transaction, SHARD_PREFIX)) {
            ShardKey key = parseShardKey(entry.key());
            if (key != null && key.day().isBefore(today)) {
                grouped.computeIfAbsent(new DayTopic(key.day(), key.topic()), ignored -> new ArrayList<>()).add(entry);
            }
        }
        return grouped;
    }

    /**
     * Folds the given shards for one {@code (day, topic)} into its canonical {@code day/} row in
     * one transaction. Each shard is deleted with {@link ExtensionData#deleteIf} at the version it
     * was read at, so a shard updated concurrently or already compacted by another leader is skipped
     * rather than lost or double-counted.
     *
     * @return how many shard entries were folded and removed
     */
    int compactGroup(StoreTransaction transaction, DayTopic group, List<ExtensionEntry> shards) throws SQLException {
        Counts folded = Counts.ZERO;
        int compacted = 0;
        for (ExtensionEntry shard : shards) {
            if (data.deleteIf(transaction, shard.key(), shard.version())) {
                folded = folded.plus(decode(shard.key(), shard.value()));
                compacted++;
            }
        }
        if (compacted > 0 && !folded.isEmpty()) {
            Counts toAdd = folded;
            String key = dayKey(group.day(), group.topic());
            data.update(transaction, key, existing -> encode((existing == null ? Counts.ZERO : decode(key, existing)).plus(toAdd)));
        }
        return compacted;
    }

    static String shardKey(LocalDate day, String topic, String shardId) {
        return SHARD_PREFIX + day + "/" + topic + "/" + shardId;
    }

    static String dayKey(LocalDate day, String topic) {
        return DAY_PREFIX + day + "/" + topic;
    }

    /**
     * Longest common ISO date prefix shared by every date in {@code [from, to]} for 4-digit years
     * (where ISO-8601 lexicographical order matches chronological order), narrowing prefix scans.
     */
    static String datePrefix(LocalDate from, LocalDate to) {
        if (from.getYear() < 0 || from.getYear() > 9999 || to.getYear() < 0 || to.getYear() > 9999) {
            return "";
        }
        String a = from.toString();
        String b = to.toString();
        if (a.equals(b)) {
            return a + "/";
        }
        int length = Math.min(a.length(), b.length());
        int index = 0;
        while (index < length && a.charAt(index) == b.charAt(index)) {
            index++;
        }
        return a.substring(0, index);
    }

    static @Nullable DayTopic parseDayKey(String key) {
        if (!key.startsWith(DAY_PREFIX)) {
            return null;
        }
        String rest = key.substring(DAY_PREFIX.length());
        int slash = rest.indexOf('/');
        if (slash < 1 || slash == rest.length() - 1) {
            return null;
        }
        String topic = rest.substring(slash + 1);
        if (topic.indexOf('/') >= 0) {
            return null;
        }
        LocalDate day = parseDate(rest.substring(0, slash));
        return day == null ? null : new DayTopic(day, topic);
    }

    static @Nullable ShardKey parseShardKey(String key) {
        if (!key.startsWith(SHARD_PREFIX)) {
            return null;
        }
        String rest = key.substring(SHARD_PREFIX.length());
        int first = rest.indexOf('/');
        if (first < 1) {
            return null;
        }
        int second = rest.indexOf('/', first + 1);
        if (second <= first + 1 || second == rest.length() - 1) {
            return null;
        }
        LocalDate day = parseDate(rest.substring(0, first));
        return day == null ? null : new ShardKey(day, rest.substring(first + 1, second), rest.substring(second + 1));
    }

    private static @Nullable LocalDate parseDate(String text) {
        try {
            return LocalDate.parse(text);
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    private static boolean inRange(LocalDate day, LocalDate from, LocalDate to) {
        return !day.isBefore(from) && !day.isAfter(to);
    }

    static String encode(Counts counts) {
        return counts.succeeded() + "," + counts.filtered() + "," + counts.deadLetters() + ","
            + counts.failedAttempts() + "," + counts.delayed() + "," + counts.suspended() + ","
            + counts.discarded() + "," + counts.cancelled() + "," + counts.expired();
    }

    static Counts decode(String key, String value) {
        String[] parts = value.split(",", -1);
        if (parts.length != 6 && parts.length != 8 && parts.length != 9) {
            throw new IllegalStateException("Rollup entry " + key + " is stored as something else: " + value);
        }
        try {
            return Counts.of(
                Long.parseLong(parts[0]),
                Long.parseLong(parts[1]),
                Long.parseLong(parts[2]),
                Long.parseLong(parts[3]),
                Long.parseLong(parts[4]),
                Long.parseLong(parts[5]),
                parts.length >= 8 ? Long.parseLong(parts[6]) : 0L,
                parts.length >= 8 ? Long.parseLong(parts[7]) : 0L,
                parts.length == 9 ? Long.parseLong(parts[8]) : 0L);
        } catch (NumberFormatException e) {
            throw new IllegalStateException("Rollup entry " + key + " has non-numeric counts: " + value, e);
        }
    }
}
