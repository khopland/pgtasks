package io.github.khopland.pgtasks.rollup;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Decisions;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.ExtensionEntry;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end outcome rollup tests running on both InMemoryTaskStore and PostgresTaskStore. */
class OutcomeRollupTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private static final TopicRef<String> BILLING = TopicRef.of("billing", String.class);
    private static final Retry FAST_RETRY = Retry.exponential(Duration.ofMillis(10), Duration.ofMillis(20))
        .attempts(2)
        .deadLetterAt(IllegalArgumentException.class)
        .notCounting(IllegalStateException.class);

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

    private static List<ExtensionEntry> entries(TaskStore store, String prefix) {
        ExtensionContext[] reader = new ExtensionContext[1];
        TaskEngine.builder()
            .store(store)
            .extension(Extension.of("OutcomeRollup", context -> reader[0] = context))
            .build();
        return reader[0].transact("Reading rollup entries", transaction -> reader[0].data().list(transaction, prefix));
    }

    private static void seedShard(TaskStore store, LocalDate day, String topic, String shardId, Counts counts) {
        ExtensionContext[] writer = new ExtensionContext[1];
        TaskEngine.builder()
            .store(store)
            .extension(Extension.of("OutcomeRollup", context -> writer[0] = context))
            .build();
        StoredRollups rollups = new StoredRollups(writer[0].data());
        writer[0].transact("Seeding rollup shard", transaction -> {
            rollups.addToShard(transaction, day, topic, shardId, counts);
            return null;
        });
    }

    @EveryStore
    @DisplayName("Counts every task decision outcome accurately on both stores")
    void counts_all_outcomes_accurately(TaskStore store) {
        OutcomeRollup rollup = new OutcomeRollup();
        AtomicInteger delayedRuns = new AtomicInteger();
        AtomicInteger unavailableRuns = new AtomicInteger();

        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> switch (task.payload()) {
                case "ok" -> Decision.success();
                case "skip" -> Decision.filtered("not needed");
                case "dead-direct" -> Decision.failed(new IllegalArgumentException("bad payload"));
                case "retry-then-dead" -> Decision.failed(new RuntimeException("always fails"));
                case "unavailable-then-ok" -> unavailableRuns.incrementAndGet() == 1
                    ? Decision.failed(new IllegalStateException("downstream unavailable"))
                    : Decision.success();
                case "delay-then-ok" -> delayedRuns.incrementAndGet() == 1
                    ? Decision.later(Duration.ofMillis(15))
                    : Decision.success();
                case "suspend" -> Decision.suspended();
                default -> throw new AssertionError("Unexpected payload: " + task.payload());
            }), options -> options.retry(FAST_RETRY).batchSize(1).concurrency(1)))
            .build()
            .start());

        LocalDate today = LocalDate.ofInstant(store.clock().instant(), ZoneOffset.UTC);

        engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
            Creation.of("id-ok-1", "ok"),
            Creation.of("id-ok-2", "ok"),
            Creation.of("id-skip", "skip"),
            Creation.of("id-dead-direct", "dead-direct"),
            Creation.of("id-retry-dead", "retry-then-dead"),
            Creation.of("id-unavail", "unavailable-then-ok"),
            Creation.of("id-delay", "delay-then-ok"),
            Creation.of("id-suspend", "suspend")));

        TaskTester.of(engine).drain(WORK);

        // Expected:
        // - succeeded: 2 ("ok") + 1 ("unavailable-then-ok" 2nd run) + 1 ("delay-then-ok" 2nd run) = 4
        // - filtered: 1 ("skip")
        // - deadLetters: 1 ("dead-direct") + 1 ("retry-then-dead" 2nd attempt) = 2
        // - failedAttempts: 1 ("retry-then-dead" 1st attempt) + 1 ("unavailable-then-ok" 1st run) = 2
        // - delayed: 1 ("delay-then-ok" 1st run)
        // - suspended: 1 ("suspend")
        Counts expected = Counts.of(4, 1, 2, 2, 1, 1);

        assertThat(rollup.daily(today, today)).containsExactly(new DailyCounts(today, "work", expected));
        assertThat(rollup.daily(WORK, today, today)).containsExactly(new DailyCounts(today, "work", expected));
        assertThat(rollup.daily("work", today, today)).containsExactly(new DailyCounts(today, "work", expected));
        assertThat(rollup.totals(today, today)).containsExactlyEntriesOf(Map.of("work", expected));
        assertThat(expected.finished()).isEqualTo(7);
        assertThat(expected.total()).isEqualTo(11);
    }

    @EveryStore
    @DisplayName("Rolled-back completions from BatchResource or CompletionHook veto leave zero phantom counts")
    void rollback_safety_leaves_zero_phantom_counts(TaskStore store) {
        OutcomeRollup rollup = new OutcomeRollup();
        AtomicBoolean vetoResource = new AtomicBoolean(true);
        AtomicBoolean vetoHook = new AtomicBoolean(false);

        BatchResource<Void> resourceVeto = new BatchResource<>() {
            @Override
            public Void open(TopicRef<?> topic, List<Task<?>> tasks) {
                return null;
            }

            @Override
            public void beforeCommit(Void state, Decisions decisions, Connection connection) {
                if (vetoResource.get()) {
                    throw new IllegalStateException("resource veto");
                }
            }
        };

        // Registered AFTER OutcomeRollup so OutcomeRollup writes to ExtensionData first, then this
        // hook throws and forces the completion transaction to roll back.
        Extension hookVeto = Extension.of("VetoAfterRollup", context -> context.completionHook(batch -> {
            if (vetoHook.get()) {
                throw new IllegalStateException("completion hook veto");
            }
        }));

        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .extension(hookVeto)
            .configure("work", tasks -> tasks.eachTask(WORK, task -> { },
                options -> options.resources(resourceVeto)
                    .retry(Retry.exponential(Duration.ofHours(1), Duration.ofHours(1)).attempts(5))))
            .build()
            .start());

        TaskTester tester = TaskTester.of(engine);
        LocalDate today = LocalDate.ofInstant(store.clock().instant(), ZoneOffset.UTC);

        // 1. BatchResource veto rolls back completion.
        engine.tasks().independently().push(WORK, "res-veto", "payload");
        tester.awaitIdle();
        assertThat(rollup.daily(today, today)).as("BatchResource veto leaves zero phantom counts").isEmpty();

        // 2. CompletionHook veto after OutcomeRollup wrote to ExtensionData rolls back the shard update.
        vetoResource.set(false);
        vetoHook.set(true);
        engine.tasks().independently().push(WORK, "hook-veto", "payload");
        tester.awaitIdle();
        assertThat(rollup.daily(today, today)).as("CompletionHook rollback leaves zero phantom counts").isEmpty();

        // 3. Once vetoes are lifted, a real completion commits its exact count.
        vetoHook.set(false);
        engine.tasks().independently().push(WORK, "ok", "payload");
        tester.awaitIdle();
        assertThat(rollup.totals(today, today)).containsExactlyEntriesOf(Map.of("work", Counts.of(1, 0, 0, 0, 0, 0)));
    }

    @EveryStore
    @DisplayName("Multi-node concurrent completions keep separate shards and compact closed days without losing counts")
    void multi_node_concurrent_completions_and_compaction(TaskStore store) {
        OutcomeRollup rollup = new OutcomeRollup();
        for (int node = 1; node <= 3; node++) {
            track(TaskEngine.builder()
                .store(store)
                .node("node-" + node)
                .extension(rollup)
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { },
                    options -> options.concurrency(4).batchSize(5)))
                .build()
                .start());
        }

        LocalDate today = LocalDate.ofInstant(store.clock().instant(), ZoneOffset.UTC);
        LocalDate yesterday = today.minusDays(1);

        // Run 120 concurrent tasks across the 3 nodes today.
        int totalTasks = 120;
        List<Creation<String>> creations = new ArrayList<>(totalTasks);
        for (int i = 0; i < totalTasks; i++) {
            creations.add(Creation.of("task-" + i, "payload-" + i));
        }
        engines.getFirst().tasks().independently().push(WORK, Insertion.APPEND, creations);
        TaskTester.of(engines).awaitIdle();

        // Seed yesterday's multi-node shards after awaitIdle (which runs leader housekeeping) so we
        // can assert exact totals both before and after explicit compactNow() on both stores.
        seedShard(store, yesterday, "work", "11111111", Counts.of(10, 1, 0, 2, 0, 0));
        seedShard(store, yesterday, "work", "22222222", Counts.of(15, 2, 1, 0, 3, 0));
        seedShard(store, yesterday, "work", "33333333", Counts.of(5, 0, 0, 1, 0, 1));
        seedShard(store, yesterday, "billing", "11111111", Counts.of(7, 0, 0, 0, 0, 0));
        seedShard(store, yesterday, "billing", "22222222", Counts.of(3, 1, 0, 0, 0, 0));

        Counts expectedYesterdayWork = Counts.of(30, 3, 1, 3, 3, 1);
        Counts expectedYesterdayBilling = Counts.of(10, 1, 0, 0, 0, 0);
        Counts expectedTodayWork = Counts.of(totalTasks, 0, 0, 0, 0, 0);
        // totals() documents topic-name order, so build the expectation with matching order.
        Map<String, Counts> expectedTotals = new TreeMap<>(Map.of(
            "billing", expectedYesterdayBilling,
            "work", expectedYesterdayWork.plus(expectedTodayWork)));

        // Before compaction: exact counts across yesterday's shards and today's live shards.
        assertThat(rollup.daily(yesterday, today)).containsExactly(
            new DailyCounts(yesterday, "billing", expectedYesterdayBilling),
            new DailyCounts(yesterday, "work", expectedYesterdayWork),
            new DailyCounts(today, "work", expectedTodayWork));
        assertThat(entries(store, "shard/" + yesterday + "/")).hasSize(5);
        assertThat(entries(store, "day/" + yesterday + "/")).isEmpty();

        List<ExtensionEntry> todayShardsBefore = entries(store, "shard/" + today + "/");
        assertThat(todayShardsBefore).isNotEmpty();

        // Compact closed days.
        int compacted = rollup.compactNow();
        assertThat(compacted).isEqualTo(5);

        // Yesterday's shards are gone and replaced by single canonical day/ rows.
        assertThat(entries(store, "shard/" + yesterday + "/")).isEmpty();
        assertThat(entries(store, "day/" + yesterday + "/"))
            .extracting(ExtensionEntry::key)
            .containsExactly("day/" + yesterday + "/billing", "day/" + yesterday + "/work");

        // Today's shards are untouched.
        assertThat(entries(store, "shard/" + today + "/"))
            .extracting(ExtensionEntry::key)
            .containsExactlyElementsOf(todayShardsBefore.stream().map(ExtensionEntry::key).toList());
        assertThat(entries(store, "day/" + today + "/")).isEmpty();

        // Exact counts after compaction match before compaction 100%.
        assertThat(rollup.daily(yesterday, today)).containsExactly(
            new DailyCounts(yesterday, "billing", expectedYesterdayBilling),
            new DailyCounts(yesterday, "work", expectedYesterdayWork),
            new DailyCounts(today, "work", expectedTodayWork));
        assertThat(rollup.totals(yesterday, today)).containsExactlyEntriesOf(expectedTotals);

        // Calling compactNow again is a no-op.
        assertThat(rollup.compactNow()).isZero();
    }

    @EveryStore
    @DisplayName("Daily rollup counts survive full retention purge of finished tasks")
    void counts_survive_full_retention_purge(TaskStore store) {
        OutcomeRollup rollup = new OutcomeRollup();
        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task ->
                task.payload().equals("skip") ? Decision.filtered("not needed") : Decision.success())))
            .build()
            .start());

        TaskTester tester = TaskTester.of(engine);
        LocalDate today = LocalDate.ofInstant(store.clock().instant(), ZoneOffset.UTC);

        List<Pushed> pushed = engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
            Creation.of("t1", "ok"),
            Creation.of("t2", "ok"),
            Creation.of("t3", "ok"),
            Creation.of("t4", "skip"),
            Creation.of("t5", "skip")));
        tester.awaitIdle();

        Instant future = store.clock().instant().plusSeconds(60);
        assertThat(engine.admin().purge("work", Outcome.SUCCEEDED, future)).isEqualTo(3);
        assertThat(engine.admin().purge("work", Outcome.FILTERED, future)).isEqualTo(2);

        for (Pushed item : pushed) {
            assertThat(tester.find(item.findId().orElseThrow())).as("task history purged").isEmpty();
        }

        Counts expected = Counts.of(3, 2, 0, 0, 0, 0);
        assertThat(rollup.daily(today, today)).containsExactly(new DailyCounts(today, "work", expected));
        assertThat(rollup.totals(today, today)).containsExactlyEntriesOf(Map.of("work", expected));
    }

    @EveryStore
    @DisplayName("The outcome-history operator view reports today, 30-day, YoY rows and per-topic states")
    void operator_view_rows_and_topic_states(TaskStore store) {
        OutcomeRollup rollup = new OutcomeRollup();
        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .configure("work", tasks -> tasks
                .eachTask(WORK, task -> { })
                .eachTask(BILLING, task -> { }))
            .build()
            .start());

        LocalDate today = LocalDate.ofInstant(store.clock().instant(), ZoneOffset.UTC);
        LocalDate tenDaysAgo = today.minusDays(10);
        LocalDate lastYear = LocalDate.of(today.getYear() - 1, 6, 15);

        // Seed history and today's volume (1,238 seeded + 2 executed = 1,240 succeeded today).
        seedShard(store, lastYear, "work", "hist0001", Counts.of(1_000, 0, 0, 0, 0, 0));
        seedShard(store, tenDaysAgo, "work", "hist0002", Counts.of(500, 0, 0, 0, 0, 0));
        seedShard(store, today, "work", "seed0001", Counts.of(1_238, 0, 0, 0, 0, 0));
        rollup.compactNow();

        engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
            Creation.of("a", "ok"),
            Creation.of("b", "ok")));
        TaskTester.of(engine).awaitIdle();

        OperatorView view = engine.operatorViews().stream()
            .filter(each -> each.name().equals("outcome-history"))
            .findFirst()
            .orElseThrow();

        assertThat(view.title()).isEqualTo("Outcome history");
        assertThat(view.columns()).extracting(OperatorView.Column::key)
            .containsExactly("topic", "today", "last30Days", "thisYear", "previousYear", "yoy");

        assertThat(view.rows()).singleElement().satisfies(row -> {
            assertThat(row.key()).isEqualTo("work");
            assertThat(row.values())
                .containsEntry("topic", "work")
                .containsEntry("today", "1,240 succeeded")
                .containsEntry("last30Days", "1,740 succeeded")
                .containsEntry("previousYear", "1,000 succeeded");
            // When today is in the first 10 days of January, tenDaysAgo fell in the previous year.
            if (tenDaysAgo.getYear() == today.getYear()) {
                assertThat(row.values())
                    .containsEntry("thisYear", "1,740 succeeded")
                    .containsEntry("yoy", "+740 (+74.0%)");
            }
        });

        assertThat(view.topic("work")).isEqualTo(OperatorView.TopicState.of("1,240 succeeded today"));
        assertThat(view.topic("billing")).as("idle topic has no status").isNull();
        assertThat(view.topics(Set.of("work", "billing")))
            .containsExactlyEntriesOf(Map.of("work", OperatorView.TopicState.of("1,240 succeeded today")));
    }

    @EveryStore
    @DisplayName("Admin discard and cancel outcomes are counted in daily rollups and shown in operator view")
    void records_admin_discard_and_cancel_outcomes(TaskStore store) {
        OutcomeRollup rollup = new OutcomeRollup();
        TaskEngine engine = track(TaskEngine.builder()
            .store(store)
            .extension(rollup)
            .configure("work", tasks -> tasks
                .topic(WORK, batch -> batch.decide(task -> Decision.failed("boom")),
                    options -> options.retry(Retry.none()))
                .eachTask(BILLING, task -> { }))
            .build()
            .start());

        TaskTester tester = TaskTester.of(engine);
        long failId = engine.tasks().independently().push(WORK, "f1", "fail").id();
        tester.awaitIdle();
        long cancelId = engine.tasks().independently()
            .push(WORK, Insertion.APPEND, List.of(Creation.of("c1", "ok").asSuspended())).getFirst().id();
        long billingCancelId = engine.tasks().independently()
            .push(BILLING, Insertion.APPEND, List.of(Creation.of("b1", "ok").asSuspended())).getFirst().id();

        assertThat(engine.admin().discard(WORK.name(), List.of(failId))).isOne();
        assertThat(engine.admin().cancel(WORK.name(), List.of(cancelId))).isOne();
        assertThat(engine.admin().cancel(BILLING.name(), List.of(billingCancelId))).isOne();

        LocalDate today = LocalDate.ofInstant(store.clock().instant(), ZoneOffset.UTC);
        Counts counts = rollup.totals(today, today).get("work");
        assertThat(counts).isEqualTo(Counts.of(0, 0, 1, 0, 0, 0, 1, 1));
        assertThat(counts.discarded()).isEqualTo(1);
        assertThat(counts.cancelled()).isEqualTo(1);

        OperatorView view = engine.operatorViews().stream()
            .filter(each -> each.name().equals("outcome-history"))
            .findFirst()
            .orElseThrow();
        assertThat(view.topic("work")).isEqualTo(OperatorView.TopicState.of("1 dead-lettered, 1 discarded, 1 cancelled today"));
        assertThat(view.topic("billing")).isEqualTo(OperatorView.TopicState.of("1 cancelled today"));
        assertThat(view.rows()).anySatisfy(row -> {
            assertThat(row.key()).isEqualTo("billing");
            assertThat(row.values()).containsEntry("today", "1 cancelled");
        });
    }
}
