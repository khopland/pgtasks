package io.github.khopland.pgtasks.rollup;

import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.engine.extension.CompletionHook;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.spi.ExtensionEntry;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Records exact daily outcome counts per topic and compares periods or years, surviving retention
 * purges and partition drops with zero cross-node write contention and no schema migration of its
 * own.
 *
 * <pre>
 * OutcomeRollup rollup = new OutcomeRollup();
 * TaskEngine engine = TaskEngine.builder()
 *     .dataSource(dataSource)
 *     .extension(rollup)
 *     .set(OutcomeRollup.ZONE, ZoneId.of("Europe/Oslo"))
 *     ...
 *     .build()
 *     .start();
 *
 * List&lt;PeriodComparison&gt; yoy = rollup.compareYears(2025, 2026);
 * </pre>
 *
 * <p>With Spring, declare an {@code OutcomeRollup} bean instead. Each installed engine writes batch
 * outcomes to its own per-node shard key ({@code shard/<day>/<topic>/<shardId>}) inside the batch's
 * completion transaction via {@link CompletionHook}, so two nodes never contend on the same row
 * lock, and rolled-back completions leave no phantom counts. A leader housekeeping job
 * ({@code rollup compaction}) folds closed days' shards into one canonical {@code day/<day>/<topic>}
 * entry per day and topic. Queries transparently sum compacted day rows and any live shards, so
 * counts are exact before and after compaction.
 *
 * <p>Its {@code outcome-history} operator view shows each topic's today, last-30-days, and
 * year-over-year totals in the starter's endpoint and dashboard, and summarizes today's completions
 * next to each topic.
 */
public final class OutcomeRollup implements Extension {

    /** The default time zone for daily bucket boundaries: UTC. */
    public static final ZoneId DEFAULT_ZONE = ZoneOffset.UTC;

    /** How often the leader compacts closed days' shards unless set. */
    public static final Duration DEFAULT_COMPACT_INTERVAL = Duration.ofMinutes(15);

    /**
     * Time zone for daily bucket boundaries: UTC unless set. An engine-wide setting:
     * {@code TaskEngine.builder().set(OutcomeRollup.ZONE, ZoneId.of("Europe/Oslo"))}, or the
     * override {@code extensions.rollup.zone} (in Spring {@code pgtasks.extensions.rollup.zone}).
     */
    public static final SettingKey<ZoneId> ZONE =
        SettingKey.of("rollup.zone", ZoneId.class, DEFAULT_ZONE, OutcomeRollup::parseZone);

    /**
     * How often the leader compacts closed days' node shards into canonical daily entries: 15
     * minutes unless set. An engine-wide setting:
     * {@code TaskEngine.builder().set(OutcomeRollup.COMPACT_INTERVAL, ...)}, or the override
     * {@code extensions.rollup.compact-interval} (in Spring
     * {@code pgtasks.extensions.rollup.compact-interval}), which takes {@code 15m} or ISO-8601.
     */
    public static final SettingKey<Duration> COMPACT_INTERVAL =
        SettingKey.duration("rollup.compact-interval", DEFAULT_COMPACT_INTERVAL).checking(interval -> {
            if (!interval.isPositive()) {
                throw new IllegalArgumentException("must be positive, not " + interval);
            }
        });

    /** The leader job that compacts closed days' shards. */
    static final String COMPACT_JOB = "rollup compaction";

    private static final Logger LOGGER = LoggerFactory.getLogger(OutcomeRollup.class);
    private static final SecureRandom RANDOM = new SecureRandom();

    /** One per running engine this is installed in: one instance may outlive many engines, as in tests. */
    private final List<Runner> runners = new CopyOnWriteArrayList<>();

    /** Creates the extension; one instance may be installed in any number of engines. */
    public OutcomeRollup() {
    }

    @Override
    public String name() {
        return "OutcomeRollup";
    }

    @Override
    public List<SettingKey<?>> engineSettings() {
        return List.of(ZONE, COMPACT_INTERVAL);
    }

    @Override
    public void install(ExtensionContext context) {
        ZoneId zone = context.setting(ZONE);
        Duration compactInterval = context.setting(COMPACT_INTERVAL);
        String shardId = String.format(Locale.ROOT, "%08x", RANDOM.nextInt());
        Runner runner = new Runner(context, new StoredRollups(context.data()), zone, shardId);
        context.completionHook(runner::record);
        runner.job = context.job(HousekeepingJob.leader(COMPACT_JOB, compactInterval, runner::compactIfLeader));
        context.onStart(() -> runners.add(runner));
        context.onStop(() -> runners.remove(runner));
        context.operatorView(runner.view());
    }

    /**
     * Daily outcome counts across all topics for {@code [from, to]} inclusive, ordered by day and
     * then by topic name. Combines compacted daily rows and uncompacted node shards seamlessly.
     *
     * @throws IllegalArgumentException if {@code to} is before {@code from}
     * @throws IllegalStateException    unless this is installed in a running engine
     */
    public List<DailyCounts> daily(LocalDate from, LocalDate to) {
        checkRange(from, to);
        return installed().daily(null, from, to);
    }

    /**
     * Daily outcome counts for one topic across {@code [from, to]} inclusive, ordered by day.
     * Combines compacted daily rows and uncompacted node shards seamlessly.
     *
     * @throws IllegalArgumentException if {@code to} is before {@code from}
     * @throws IllegalStateException    unless this is installed in a running engine
     */
    public List<DailyCounts> daily(String topic, LocalDate from, LocalDate to) {
        Objects.requireNonNull(topic, "topic");
        checkRange(from, to);
        return installed().daily(topic, from, to);
    }

    /**
     * Daily outcome counts for one topic across {@code [from, to]} inclusive, ordered by day; see
     * {@link #daily(String, LocalDate, LocalDate)}.
     *
     * @throws IllegalArgumentException if {@code to} is before {@code from}
     * @throws IllegalStateException    unless this is installed in a running engine
     */
    public List<DailyCounts> daily(TopicRef<?> topic, LocalDate from, LocalDate to) {
        return daily(Objects.requireNonNull(topic, "topic").name(), from, to);
    }

    /**
     * Summed outcome counts per topic across {@code [from, to]} inclusive, in topic name order.
     *
     * @throws IllegalArgumentException if {@code to} is before {@code from}
     * @throws IllegalStateException    unless this is installed in a running engine
     */
    public Map<String, Counts> totals(LocalDate from, LocalDate to) {
        checkRange(from, to);
        return sumByTopic(installed().daily(null, from, to));
    }

    /**
     * Side-by-side topic comparison across two full calendar years ({@code yearA} as {@code first}
     * and {@code yearB} as {@code second}), in topic name order.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public List<PeriodComparison> compareYears(int yearA, int yearB) {
        return comparePeriods(
            LocalDate.of(yearA, 1, 1), LocalDate.of(yearA, 12, 31),
            LocalDate.of(yearB, 1, 1), LocalDate.of(yearB, 12, 31));
    }

    /**
     * Side-by-side topic comparison across two date ranges ({@code [fromA, toA]} as {@code first}
     * and {@code [fromB, toB]} as {@code second}), in topic name order.
     *
     * @throws IllegalArgumentException if {@code toA} is before {@code fromA} or {@code toB} is before {@code fromB}
     * @throws IllegalStateException    unless this is installed in a running engine
     */
    public List<PeriodComparison> comparePeriods(LocalDate fromA, LocalDate toA, LocalDate fromB, LocalDate toB) {
        checkRange(fromA, toA);
        checkRange(fromB, toB);
        return installed().comparePeriods(fromA, toA, fromB, toB);
    }

    /**
     * Compacts all closed-day shards (strictly before today in the configured zone) into canonical
     * {@code day/} entries right now. Safe to call on any node at any time, including concurrently
     * with the leader compaction job.
     *
     * @return how many shard entries were folded and removed
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public int compactNow() {
        return installed().compact(false);
    }

    private Runner installed() {
        return runners.stream().findFirst().orElseThrow(() -> new IllegalStateException("OutcomeRollup isn't installed in a running engine"));
    }

    private static void checkRange(LocalDate from, LocalDate to) {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        if (to.isBefore(from)) {
            throw new IllegalArgumentException("End date " + to + " must not be before start date " + from);
        }
    }

    private static ZoneId parseZone(String text) {
        try {
            return ZoneId.of(text);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("unknown time zone '" + text + "': " + e.getMessage(), e);
        }
    }

    static Counts tally(List<BatchListener.Completed> tasks) {
        long succeeded = 0;
        long filtered = 0;
        long deadLetters = 0;
        long failedAttempts = 0;
        long delayed = 0;
        long suspended = 0;
        long discarded = 0;
        long cancelled = 0;
        long expired = 0;
        for (BatchListener.Completed task : tasks) {
            switch (task.result()) {
                case SUCCEEDED -> succeeded++;
                case FILTERED -> filtered++;
                case DEAD_LETTERED -> deadLetters++;
                case RETRYING, UNAVAILABLE -> failedAttempts++;
                case DELAYED -> delayed++;
                case SUSPENDED -> suspended++;
                case DISCARDED -> discarded++;
                case CANCELLED -> cancelled++;
                case EXPIRED -> expired++;
            }
        }
        return Counts.of(succeeded, filtered, deadLetters, failedAttempts, delayed, suspended, discarded, cancelled, expired);
    }

    private static Map<String, Counts> sumByTopic(List<DailyCounts> rows) {
        Map<String, Counts> totals = new TreeMap<>();
        for (DailyCounts row : rows) {
            totals.merge(row.topic(), row.counts(), Counts::plus);
        }
        return Collections.unmodifiableMap(totals);
    }

    /** One engine's completion recording, compaction, queries, and operator view. */
    private static final class Runner {

        private final ExtensionContext context;
        private final StoredRollups store;
        private final ZoneId zone;
        private final String shardId;
        private ExtensionContext.@Nullable Job job;

        Runner(ExtensionContext context, StoredRollups store, ZoneId zone, String shardId) {
            this.context = context;
            this.store = store;
            this.zone = zone;
            this.shardId = shardId;
        }

        private LocalDate today() {
            return LocalDate.ofInstant(context.clock().instant(), zone);
        }

        void record(CompletionHook.Completing batch) throws SQLException {
            Counts delta = tally(batch.tasks());
            if (delta.isEmpty()) {
                return;
            }
            store.addToShard(batch.transaction(), today(), batch.topic().name(), shardId, delta);
        }

        void compactIfLeader() {
            compact(true);
        }

        int compact(boolean respectLease) {
            LocalDate today = today();
            Map<StoredRollups.DayTopic, List<ExtensionEntry>> closed = context.transact("Reading closed rollup shards",
                transaction -> store.closedShards(transaction, today));
            if (closed.isEmpty()) {
                return 0;
            }
            int compacted = 0;
            ExtensionContext.Job leaderJob = job;
            for (Map.Entry<StoredRollups.DayTopic, List<ExtensionEntry>> entry : closed.entrySet()) {
                if (respectLease && leaderJob != null && !leaderJob.runsHere()) {
                    break;
                }
                StoredRollups.DayTopic group = entry.getKey();
                List<ExtensionEntry> shards = entry.getValue();
                compacted += context.transact("Compacting rollup for " + group.topic() + " on " + group.day(),
                    transaction -> store.compactGroup(transaction, group, shards));
            }
            if (compacted > 0) {
                LOGGER.debug("Compacted {} rollup shard(s) before {}", compacted, today);
            }
            return compacted;
        }

        List<DailyCounts> daily(@Nullable String topic, LocalDate from, LocalDate to) {
            return context.transact("Reading daily outcome rollups", transaction -> store.daily(transaction, topic, from, to));
        }

        List<PeriodComparison> comparePeriods(LocalDate fromA, LocalDate toA, LocalDate fromB, LocalDate toB) {
            return context.transact("Comparing outcome rollup periods", transaction -> {
                Map<String, Counts> first = sumByTopic(store.daily(transaction, null, fromA, toA));
                Map<String, Counts> second = sumByTopic(store.daily(transaction, null, fromB, toB));
                Set<String> topics = new TreeSet<>();
                topics.addAll(first.keySet());
                topics.addAll(second.keySet());
                List<PeriodComparison> comparisons = new ArrayList<>(topics.size());
                for (String topic : topics) {
                    comparisons.add(new PeriodComparison(topic, first.getOrDefault(topic, Counts.ZERO), second.getOrDefault(topic, Counts.ZERO)));
                }
                return List.copyOf(comparisons);
            });
        }

        OperatorView view() {
            return new OperatorView() {
                @Override
                public String name() {
                    return "outcome-history";
                }

                @Override
                public String title() {
                    return "Outcome history";
                }

                @Override
                public String note() {
                    return "Daily outcome rollups per topic, kept in extension data beyond task retention. Buckets follow " + zone + ".";
                }

                @Override
                public List<Column> columns() {
                    return List.of(
                        Column.of("topic", "Topic", Column.Kind.TOPIC),
                        Column.text("today", "Today"),
                        Column.text("last30Days", "Last 30 days"),
                        Column.text("thisYear", "This year"),
                        Column.text("previousYear", "Previous year"),
                        Column.text("yoy", "YoY"));
                }

                @Override
                public List<Row> rows() {
                    LocalDate today = today();
                    LocalDate thirtyDaysAgo = today.minusDays(29);
                    int currentYear = today.getYear();
                    int previousYear = currentYear - 1;
                    LocalDate start = LocalDate.of(previousYear, 1, 1);

                    List<DailyCounts> entries = daily(null, start, today);
                    Set<String> topics = new TreeSet<>();
                    Map<String, Counts> todayMap = new LinkedHashMap<>();
                    Map<String, Counts> last30Map = new LinkedHashMap<>();
                    Map<String, Counts> thisYearMap = new LinkedHashMap<>();
                    Map<String, Counts> prevYearMap = new LinkedHashMap<>();

                    for (DailyCounts entry : entries) {
                        String topic = entry.topic();
                        LocalDate day = entry.day();
                        Counts counts = entry.counts();
                        topics.add(topic);
                        if (day.equals(today)) {
                            todayMap.merge(topic, counts, Counts::plus);
                        }
                        if (!day.isBefore(thirtyDaysAgo)) {
                            last30Map.merge(topic, counts, Counts::plus);
                        }
                        if (day.getYear() == currentYear) {
                            thisYearMap.merge(topic, counts, Counts::plus);
                        } else if (day.getYear() == previousYear) {
                            prevYearMap.merge(topic, counts, Counts::plus);
                        }
                    }

                    List<Row> rows = new ArrayList<>(topics.size());
                    for (String topic : topics) {
                        Counts todayCounts = todayMap.getOrDefault(topic, Counts.ZERO);
                        Counts last30Counts = last30Map.getOrDefault(topic, Counts.ZERO);
                        Counts thisYearCounts = thisYearMap.getOrDefault(topic, Counts.ZERO);
                        Counts prevYearCounts = prevYearMap.getOrDefault(topic, Counts.ZERO);
                        Map<String, Object> values = new LinkedHashMap<>();
                        values.put("topic", topic);
                        values.put("today", summarize(todayCounts));
                        values.put("last30Days", summarize(last30Counts));
                        values.put("thisYear", summarize(thisYearCounts));
                        values.put("previousYear", summarize(prevYearCounts));
                        values.put("yoy", formatYoy(prevYearCounts.succeeded(), thisYearCounts.succeeded()));
                        rows.add(new Row(topic, values, Set.of()));
                    }
                    return rows;
                }

                @Override
                public @Nullable TopicState topic(String topic) {
                    return topics(Set.of(topic)).get(topic);
                }

                @Override
                public Map<String, TopicState> topics(Set<String> topics) {
                    if (topics.isEmpty()) {
                        return Map.of();
                    }
                    LocalDate today = today();
                    Map<String, Counts> todayTotals = sumByTopic(daily(null, today, today));
                    Map<String, TopicState> states = new LinkedHashMap<>();
                    for (String topic : topics) {
                        Counts counts = todayTotals.get(topic);
                        if (counts != null && !counts.isEmpty()) {
                            states.put(topic, TopicState.of(summarize(counts) + " today"));
                        }
                    }
                    return states;
                }
            };
        }

        private static String summarize(Counts counts) {
            if (counts.isEmpty()) {
                return "0";
            }
            List<String> parts = new ArrayList<>(9);
            if (counts.succeeded() > 0) {
                parts.add(formatCount(counts.succeeded()) + " succeeded");
            }
            if (counts.filtered() > 0) {
                parts.add(formatCount(counts.filtered()) + " filtered");
            }
            if (counts.deadLetters() > 0) {
                parts.add(formatCount(counts.deadLetters()) + " dead-lettered");
            }
            if (counts.discarded() > 0) {
                parts.add(formatCount(counts.discarded()) + " discarded");
            }
            if (counts.cancelled() > 0) {
                parts.add(formatCount(counts.cancelled()) + " cancelled");
            }
            if (counts.expired() > 0) {
                parts.add(formatCount(counts.expired()) + " expired");
            }
            if (counts.failedAttempts() > 0) {
                parts.add(formatCount(counts.failedAttempts()) + (counts.failedAttempts() == 1 ? " failed attempt" : " failed attempts"));
            }
            if (counts.delayed() > 0) {
                parts.add(formatCount(counts.delayed()) + " delayed");
            }
            if (counts.suspended() > 0) {
                parts.add(formatCount(counts.suspended()) + " suspended");
            }
            return String.join(", ", parts);
        }

        private static String formatYoy(long previous, long current) {
            if (previous == 0 && current == 0) {
                return "—";
            }
            long delta = current - previous;
            String sign = delta > 0 ? "+" : "";
            if (previous == 0) {
                return sign + formatCount(delta) + " (new)";
            }
            double percent = (delta * 100.0) / previous;
            return String.format(Locale.US, "%s%,d (%s%.1f%%)", sign, delta, sign, percent);
        }

        private static String formatCount(long count) {
            return String.format(Locale.US, "%,d", count);
        }
    }

    @Override
    public String toString() {
        return "OutcomeRollup";
    }
}
