package io.github.khopland.pgtasks.rollup;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.ManualClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Time-travel, timezone, leader compaction, and YoY comparison tests on the in-memory store. */
class OutcomeRollupClockTest {

    private static final TopicRef<String> ORDERS = TopicRef.of("orders", String.class);
    private static final TopicRef<String> BILLING = TopicRef.of("billing", String.class);
    private static final TopicRef<String> LEGACY = TopicRef.of("legacy", String.class);
    private static final TopicRef<String> NEW_TOPIC = TopicRef.of("new-topic", String.class);

    private final List<TaskEngine> engines = new ArrayList<>();

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
        engines.clear();
    }

    private TaskEngine track(TaskEngine engine) {
        engines.add(engine);
        return engine;
    }

    private static List<ExtensionEntry> entries(InMemoryTaskStore store, String prefix) {
        ExtensionContext[] reader = new ExtensionContext[1];
        TaskEngine.builder()
            .store(store)
            .extension(Extension.of("OutcomeRollup", context -> reader[0] = context))
            .build();
        return reader[0].transact("Reading rollup entries", transaction -> reader[0].data().list(transaction, prefix));
    }

    @Test
    @DisplayName("Leader compaction runs automatically on TaskTester.advance and leaves today's shards untouched")
    void leader_compaction_folds_closed_days_and_keeps_today() {
        ManualClock clock = new ManualClock(Instant.parse("2026-06-10T10:00:00Z"));
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        OutcomeRollup rollup = new OutcomeRollup();

        TaskEngine nodeA = track(TaskEngine.builder()
            .store(store)
            .node("node-a")
            .extension(rollup)
            .configure("orders", tasks -> tasks.eachTask(ORDERS, task -> { }, options -> options.batchSize(1)))
            .build()
            .start());
        TaskEngine nodeB = track(TaskEngine.builder()
            .store(store)
            .node("node-b")
            .extension(rollup)
            .configure("orders", tasks -> tasks.eachTask(ORDERS, task -> { }, options -> options.batchSize(1)))
            .build()
            .start());
        TaskTester tester = TaskTester.of(nodeA, nodeB);

        // Day 1: 2026-06-10
        nodeA.tasks().independently().push(ORDERS, Insertion.APPEND, List.of(
            Creation.of("d1-1", "a"),
            Creation.of("d1-2", "b"),
            Creation.of("d1-3", "c"),
            Creation.of("d1-4", "d")));
        tester.awaitIdle();

        LocalDate june10 = LocalDate.of(2026, 6, 10);
        LocalDate june11 = LocalDate.of(2026, 6, 11);

        // Still on June 10: advancing 2 hours does NOT compact June 10.
        tester.advance(Duration.ofHours(2));
        assertThat(entries(store, "shard/2026-06-10/")).isNotEmpty();
        assertThat(entries(store, "day/2026-06-10/")).isEmpty();

        // Advance to June 11: leader compaction job runs automatically on advance!
        tester.advance(Duration.ofDays(1));
        assertThat(entries(store, "shard/2026-06-10/")).isEmpty();
        assertThat(entries(store, "day/2026-06-10/"))
            .extracting(ExtensionEntry::key)
            .containsExactly("day/2026-06-10/orders");

        // Day 2: 2026-06-11
        nodeB.tasks().independently().push(ORDERS, Insertion.APPEND, List.of(
            Creation.of("d2-1", "e"),
            Creation.of("d2-2", "f")));
        tester.awaitIdle();
        tester.advance(Duration.ofMinutes(30));

        assertThat(entries(store, "shard/2026-06-11/")).as("today's shards remain uncompacted").isNotEmpty();
        assertThat(entries(store, "day/2026-06-11/")).isEmpty();

        assertThat(rollup.daily(june10, june11)).containsExactly(
            new DailyCounts(june10, "orders", new Counts(4, 0, 0, 0, 0, 0)),
            new DailyCounts(june11, "orders", new Counts(2, 0, 0, 0, 0, 0)));
        assertThat(rollup.totals(june10, june11))
            .containsExactlyEntriesOf(Map.of("orders", new Counts(6, 0, 0, 0, 0, 0)));
    }

    @Test
    @DisplayName("compareYears and comparePeriods aggregate across multiple topics, years, and compacted/live buckets")
    void compare_years_and_periods_across_multiple_topics() {
        ManualClock clock = new ManualClock(Instant.parse("2025-02-15T12:00:00Z"));
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        OutcomeRollup rollup = new OutcomeRollup();

        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .configure("all", tasks -> tasks
                .topic(ORDERS, batch -> batch.decide(task ->
                    task.payload().equals("skip") ? Decision.filtered("skip") : Decision.success()))
                .eachTask(BILLING, task -> { })
                .eachTask(LEGACY, task -> { })
                .eachTask(NEW_TOPIC, task -> { }))
            .build()
            .start());
        TaskTester tester = TaskTester.of(engine);

        // 2025 Q1 (Feb 15): 3 orders succeeded, 1 filtered; 2 billing; 5 legacy
        engine.tasks().independently().push(ORDERS, Insertion.APPEND, List.of(
            Creation.of("25-q1-1", "ok"),
            Creation.of("25-q1-2", "ok"),
            Creation.of("25-q1-3", "ok"),
            Creation.of("25-q1-4", "skip")));
        engine.tasks().independently().push(BILLING, Insertion.APPEND, List.of(
            Creation.of("25-b-1", "ok"),
            Creation.of("25-b-2", "ok")));
        engine.tasks().independently().push(LEGACY, Insertion.APPEND, List.of(
            Creation.of("25-l-1", "ok"),
            Creation.of("25-l-2", "ok"),
            Creation.of("25-l-3", "ok"),
            Creation.of("25-l-4", "ok"),
            Creation.of("25-l-5", "ok")));
        tester.awaitIdle();

        // 2025 Q3 (Aug 10): 2 more orders succeeded
        tester.advance(Duration.between(clock.instant(), Instant.parse("2025-08-10T12:00:00Z")));
        engine.tasks().independently().push(ORDERS, Insertion.APPEND, List.of(
            Creation.of("25-q3-1", "ok"),
            Creation.of("25-q3-2", "ok")));
        tester.awaitIdle();

        // 2026 Q1 (Feb 20): 6 orders succeeded, 2 filtered; 1 billing; 4 new-topic
        tester.advance(Duration.between(clock.instant(), Instant.parse("2026-02-20T12:00:00Z")));
        engine.tasks().independently().push(ORDERS, Insertion.APPEND, List.of(
            Creation.of("26-q1-1", "ok"),
            Creation.of("26-q1-2", "ok"),
            Creation.of("26-q1-3", "ok"),
            Creation.of("26-q1-4", "ok"),
            Creation.of("26-q1-5", "ok"),
            Creation.of("26-q1-6", "ok"),
            Creation.of("26-q1-7", "skip"),
            Creation.of("26-q1-8", "skip")));
        engine.tasks().independently().push(BILLING, "26-b-1", "ok");
        engine.tasks().independently().push(NEW_TOPIC, Insertion.APPEND, List.of(
            Creation.of("26-n-1", "ok"),
            Creation.of("26-n-2", "ok"),
            Creation.of("26-n-3", "ok"),
            Creation.of("26-n-4", "ok")));
        tester.awaitIdle();

        // 2026 Q4 (Nov 5 — uncompacted today): 3 more orders succeeded
        tester.advance(Duration.between(clock.instant(), Instant.parse("2026-11-05T12:00:00Z")));
        engine.tasks().independently().push(ORDERS, Insertion.APPEND, List.of(
            Creation.of("26-q4-1", "ok"),
            Creation.of("26-q4-2", "ok"),
            Creation.of("26-q4-3", "ok")));
        tester.awaitIdle();

        // Verify full year-over-year comparison (2025 vs 2026).
        List<PeriodComparison> yoy = rollup.compareYears(2025, 2026);
        assertThat(yoy).containsExactly(
            new PeriodComparison("billing", new Counts(2, 0, 0, 0, 0, 0), new Counts(1, 0, 0, 0, 0, 0)),
            new PeriodComparison("legacy", new Counts(5, 0, 0, 0, 0, 0), Counts.ZERO),
            new PeriodComparison("new-topic", Counts.ZERO, new Counts(4, 0, 0, 0, 0, 0)),
            new PeriodComparison("orders", new Counts(5, 1, 0, 0, 0, 0), new Counts(9, 2, 0, 0, 0, 0)));

        PeriodComparison ordersYoy = yoy.get(3);
        assertThat(ordersYoy.succeededDelta()).isEqualTo(4);
        assertThat(ordersYoy.filteredDelta()).isEqualTo(1);
        assertThat(ordersYoy.deadLettersDelta()).isZero();
        assertThat(ordersYoy.failedAttemptsDelta()).isZero();
        assertThat(ordersYoy.delayedDelta()).isZero();
        assertThat(ordersYoy.suspendedDelta()).isZero();
        assertThat(ordersYoy.finishedDelta()).isEqualTo(5);

        assertThat(yoy.get(1).succeededDelta()).isEqualTo(-5);
        assertThat(yoy.get(2).succeededDelta()).isEqualTo(4);

        // Verify Q1 2025 vs Q1 2026 period comparison (excludes Q3 2025 and Q4 2026).
        List<PeriodComparison> q1 = rollup.comparePeriods(
            LocalDate.of(2025, 1, 1), LocalDate.of(2025, 3, 31),
            LocalDate.of(2026, 1, 1), LocalDate.of(2026, 3, 31));
        assertThat(q1).containsExactly(
            new PeriodComparison("billing", new Counts(2, 0, 0, 0, 0, 0), new Counts(1, 0, 0, 0, 0, 0)),
            new PeriodComparison("legacy", new Counts(5, 0, 0, 0, 0, 0), Counts.ZERO),
            new PeriodComparison("new-topic", Counts.ZERO, new Counts(4, 0, 0, 0, 0, 0)),
            new PeriodComparison("orders", new Counts(3, 1, 0, 0, 0, 0), new Counts(6, 2, 0, 0, 0, 0)));

        // Verify OperatorView reflects both years cleanly on 2026-11-05.
        OperatorView view = engine.operatorViews().stream()
            .filter(each -> each.name().equals("outcome-history"))
            .findFirst()
            .orElseThrow();
        assertThat(view.rows()).filteredOn(row -> row.key().equals("orders")).singleElement().satisfies(row ->
            assertThat(row.values())
                .containsEntry("today", "3 succeeded")
                .containsEntry("last30Days", "3 succeeded")
                .containsEntry("thisYear", "9 succeeded, 2 filtered")
                .containsEntry("previousYear", "5 succeeded, 1 filtered")
                .containsEntry("yoy", "+4 (+80.0%)"));
        assertThat(view.rows()).filteredOn(row -> row.key().equals("new-topic")).singleElement().satisfies(row ->
            assertThat(row.values()).containsEntry("yoy", "+4 (new)"));
    }

    @Test
    @DisplayName("rollup.zone controls calendar day boundaries and rejects invalid settings")
    void zone_setting_controls_day_boundaries_and_validates_settings() {
        // 2026-07-01T22:30:00Z is 2026-07-02T00:30:00+02:00 in Europe/Oslo.
        ManualClock clock = new ManualClock(Instant.parse("2026-07-01T22:30:00Z"));
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        OutcomeRollup rollup = new OutcomeRollup();

        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .set(OutcomeRollup.ZONE, ZoneId.of("Europe/Oslo"))
            .configure("orders", tasks -> tasks.eachTask(ORDERS, task -> { }))
            .build()
            .start());

        engine.tasks().independently().push(ORDERS, "midnight-oslo", "ok");
        TaskTester.of(engine).awaitIdle();

        LocalDate july1 = LocalDate.of(2026, 7, 1);
        LocalDate july2 = LocalDate.of(2026, 7, 2);

        assertThat(rollup.daily(july1, july1)).isEmpty();
        assertThat(rollup.daily(july2, july2))
            .containsExactly(new DailyCounts(july2, "orders", new Counts(1, 0, 0, 0, 0, 0)));

        // Setting parsers & checks.
        assertThat(OutcomeRollup.ZONE.parse("Europe/Oslo")).isEqualTo(ZoneId.of("Europe/Oslo"));
        assertThat(OutcomeRollup.ZONE.parse("UTC")).isEqualTo(ZoneId.of("UTC"));
        assertThat(OutcomeRollup.ZONE.defaultValue()).isEqualTo(ZoneOffset.UTC);
        assertThatThrownBy(() -> OutcomeRollup.ZONE.parse("Not/A_Zone"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("unknown time zone");

        assertThat(OutcomeRollup.COMPACT_INTERVAL.parse("5m")).isEqualTo(Duration.ofMinutes(5));
        assertThatThrownBy(() -> TaskEngine.builder().set(OutcomeRollup.COMPACT_INTERVAL, Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("rollup.compact-interval: must be positive");
    }

    @Test
    @DisplayName("Lifecycle, argument validation, and optimistic compaction safety under concurrent shard updates")
    void lifecycle_validation_and_optimistic_compaction() {
        OutcomeRollup rollup = new OutcomeRollup();
        assertThatThrownBy(() -> rollup.daily(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 1, 1)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("running engine");
        assertThatThrownBy(rollup::compactNow)
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("running engine");

        assertThatThrownBy(() -> new Counts(-1, 0, 0, 0, 0, 0))
            .isInstanceOf(IllegalArgumentException.class);

        ManualClock clock = new ManualClock(Instant.parse("2026-06-15T12:00:00Z"));
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .configure("orders", tasks -> tasks.eachTask(ORDERS, task -> { }))
            .build()
            .start());

        assertThatThrownBy(() -> rollup.daily(LocalDate.of(2026, 6, 15), LocalDate.of(2026, 6, 14)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("before start date");

        // Once stopped, queries fail cleanly.
        engine.close();
        engines.clear();
        assertThatThrownBy(() -> rollup.totals(LocalDate.of(2026, 6, 14), LocalDate.of(2026, 6, 14)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("running engine");

        // Verify optimistic deleteIf skips a shard whose version moved on concurrently (isolated store, no background job).
        InMemoryTaskStore isolated = new InMemoryTaskStore(clock);
        ExtensionContext[] ctx = new ExtensionContext[1];
        TaskEngine.builder()
            .store(isolated)
            .extension(Extension.of("OutcomeRollup", context -> ctx[0] = context))
            .build();
        StoredRollups stored = new StoredRollups(ctx[0].data());
        LocalDate closedDay = LocalDate.of(2026, 6, 14);
        ctx[0].transact("Write shard v1", tx -> {
            stored.addToShard(tx, closedDay, "orders", "aaaa1111", new Counts(10, 0, 0, 0, 0, 0));
            return null;
        });
        ExtensionEntry staleSnapshot = entries(isolated, "shard/2026-06-14/orders/aaaa1111").getFirst();
        assertThat(staleSnapshot.version()).isEqualTo(1L);

        // Simulate a concurrent completion bumping the shard from version 1 to version 2.
        ctx[0].transact("Write shard v2", tx -> {
            stored.addToShard(tx, closedDay, "orders", "aaaa1111", new Counts(5, 0, 0, 0, 0, 0));
            return null;
        });
        ExtensionEntry freshSnapshot = entries(isolated, "shard/2026-06-14/orders/aaaa1111").getFirst();
        assertThat(freshSnapshot.version()).isEqualTo(2L);

        // Compacting with the stale v1 snapshot must skip it (zero compacted, no lost update, no double count).
        int skipped = ctx[0].transact("Compact stale snapshot", tx ->
            stored.compactGroup(tx, new StoredRollups.DayTopic(closedDay, "orders"), List.of(staleSnapshot)));
        assertThat(skipped).isZero();
        List<DailyCounts> afterSkip = ctx[0].transact("Read daily", tx -> stored.daily(tx, null, closedDay, closedDay));
        assertThat(afterSkip).containsExactly(new DailyCounts(closedDay, "orders", new Counts(15, 0, 0, 0, 0, 0)));

        // Compacting with the fresh v2 snapshot folds cleanly into day/2026-06-14/orders.
        int folded = ctx[0].transact("Compact fresh snapshot", tx ->
            stored.compactGroup(tx, new StoredRollups.DayTopic(closedDay, "orders"), List.of(freshSnapshot)));
        assertThat(folded).isEqualTo(1);
        assertThat(entries(isolated, "shard/2026-06-14/")).isEmpty();
        assertThat(entries(isolated, "day/2026-06-14/")).extracting(ExtensionEntry::key)
            .containsExactly("day/2026-06-14/orders");
        List<DailyCounts> afterFold = ctx[0].transact("Read daily", tx -> stored.daily(tx, null, closedDay, closedDay));
        assertThat(afterFold).containsExactly(new DailyCounts(closedDay, "orders", new Counts(15, 0, 0, 0, 0, 0)));

        // Verify prefix narrowing helper across single day, month, year, and cross-millennium boundaries.
        assertThat(StoredRollups.datePrefix(LocalDate.of(2026, 6, 14), LocalDate.of(2026, 6, 14))).isEqualTo("2026-06-14/");
        assertThat(StoredRollups.datePrefix(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 12, 31))).isEqualTo("2026-");
        assertThat(StoredRollups.datePrefix(LocalDate.of(2025, 12, 1), LocalDate.of(2026, 1, 31))).isEqualTo("202");
        assertThat(StoredRollups.datePrefix(LocalDate.of(1999, 12, 31), LocalDate.of(2000, 1, 1))).isEmpty();
    }
}
