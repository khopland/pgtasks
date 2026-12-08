package io.github.khopland.pgtasks.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.Task;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.EffectiveSettings.Source;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.StoreTransaction;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.test.PostgresDatabase;
import io.github.khopland.pgtasks.test.PostgresExtension;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for in-place coalescing, transactional merge, concurrency, stale worker fencing,
 * and opt-in {@code keepLastOutput} carry-over across Postgres and in-memory stores.
 */
class CoalesceAndMergeTest {

    @RegisterExtension
    static PostgresExtension postgres = EngineFixture.extension();

    private static final TopicRef<String> SYNC = TopicRef.of("sync", String.class);
    private static final TopicRef<Integer> COUNTER = TopicRef.of("counter", Integer.class);
    private static final PayloadCodec<Integer> INT_CODEC = PayloadCodec.of(String::valueOf, Integer::parseInt);

    private EngineFixture fixture;

    @BeforeEach
    void setUp(PostgresDatabase database) {
        fixture = new EngineFixture(database);
    }

    @AfterEach
    void tearDown() {
        fixture.close();
    }

    @Test
    void coalesce_replaces_waiting_tasks_without_redundant_rows_and_wakes_workers() throws Exception {
        List<String> handled = new CopyOnWriteArrayList<>();
        TaskEngine engine = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .node("worker")
            .configure(tasks -> tasks.topic(SYNC, batch -> batch.decide(task -> {
                handled.add(task.identifier() + ":" + task.payload());
                return Decision.success();
            }), options -> options.pollInterval(Duration.ofMinutes(5))))
            .build();
        try {
            // Prepare topics without starting workers yet so we can inspect queued state cleanly.
            engine.prepare();
            Pushed first = engine.tasks().independently().coalesce(SYNC, "e1", "v0");
            assertThat(first.status()).isEqualTo(Pushed.Status.QUEUED);
            long id = first.findId().orElseThrow();

            // 20 consecutive coalescing updates keep the exact same row and produce zero redundant rows.
            for (int i = 1; i <= 20; i++) {
                Pushed result = engine.tasks().independently().coalesce(SYNC, Creation.of("e1", "v" + i).withPriority(i));
                assertThat(result.status()).isEqualTo(Pushed.Status.COALESCED);
                assertThat(result.id()).isEqualTo(id);
            }
            assertThat(fixture.count("SELECT count(*) FROM pgtasks.task WHERE outcome = 'redundant'")).isZero();
            assertThat(fixture.count("SELECT count(*) FROM pgtasks.queue")).isEqualTo(1);
            TaskView view = engine.admin().find(id).orElseThrow();
            assertThat(view.payload()).isEqualTo("v20");
            assertThat(view.priority()).isEqualTo(20);

            // Scheduled task updated to ready wakes an idle worker immediately (without waiting for 5 min pollInterval).
            Pushed delayed = engine.tasks().independently().coalesce(SYNC, Creation.of("e2", "late").withDelay(Duration.ofHours(1)));
            assertThat(delayed.status()).isEqualTo(Pushed.Status.QUEUED);
            engine.start();
            EngineFixture.await("e1 to run", Duration.ofSeconds(5), () -> handled.contains("e1:v20"));
            assertThat(handled).doesNotContain("e2:late");

            Pushed woken = engine.tasks().independently().coalesce(SYNC, "e2", "now");
            assertThat(woken.status()).isEqualTo(Pushed.Status.COALESCED);
            assertThat(woken.id()).isEqualTo(delayed.id());
            EngineFixture.await("coalesced scheduled task to wake worker", Duration.ofSeconds(5), () -> handled.contains("e2:now"));
            assertThat(fixture.count("SELECT count(*) FROM pgtasks.task WHERE outcome = 'redundant'")).isZero();
        } finally {
            engine.close();
        }
    }

    @Test
    void coalesce_resets_retrying_backoff_and_wakes_workers() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        List<String> payloads = new CopyOnWriteArrayList<>();
        TaskEngine engine = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .node("worker")
            .configure(tasks -> tasks.topic(SYNC, batch -> batch.decide(task -> {
                payloads.add(task.payload());
                if (attempts.incrementAndGet() == 1) {
                    return Decision.failed("transient");
                }
                return Decision.success();
            }), options -> options
                .pollInterval(Duration.ofMinutes(5))
                .retry(Retry.exponential(Duration.ofHours(1), Duration.ofHours(2)).attempts(5))))
            .build();
        try {
            engine.start();
            Pushed pushed = engine.tasks().independently().coalesce(SYNC, "retry-id", "stale");
            EngineFixture.await("first attempt to enter retrying", Duration.ofSeconds(5), () ->
                engine.admin().find(pushed.findId().orElseThrow()).map(v -> "retrying".equals(v.state())).orElse(false));

            Pushed updated = engine.tasks().independently().coalesce(SYNC, "retry-id", "fresh");
            assertThat(updated.status()).isEqualTo(Pushed.Status.COALESCED);
            assertThat(updated.id()).isEqualTo(pushed.id());

            // The handler sees "fresh" before its batch commits: wait for the stored state, not the handler.
            EngineFixture.await("fresh coalesced payload to run immediately", Duration.ofSeconds(5), () ->
                engine.admin().find(pushed.findId().orElseThrow()).map(v -> "succeeded".equals(v.state())).orElse(false));
            assertThat(payloads).containsExactly("stale", "fresh");
        } finally {
            engine.close();
        }
    }

    @Test
    void coalesce_leaves_suspended_and_dead_letter_untouched_and_queues_follow_up_behind_active() throws Exception {
        CountDownLatch inHandler = new CountDownLatch(1);
        CountDownLatch releaseHandler = new CountDownLatch(1);
        List<String> ran = new CopyOnWriteArrayList<>();
        TaskEngine engine = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .node("worker")
            .configure(tasks -> tasks.topic(SYNC, batch -> batch.decide(task -> {
                ran.add(task.identifier() + ":" + task.payload());
                if ("active-id".equals(task.identifier()) && "v1".equals(task.payload())) {
                    inHandler.countDown();
                    try {
                        releaseHandler.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                if ("dead-id".equals(task.identifier()) && "bad".equals(task.payload())) {
                    return Decision.failed("fatal");
                }
                return Decision.success();
            }), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER).retry(Retry.none())))
            .build();
        try {
            engine.start();
            Pushed suspended = engine.tasks().independently().push(SYNC, Insertion.APPEND, Creation.of("susp-id", "s1").asSuspended());
            Pushed dead = engine.tasks().independently().push(SYNC, "dead-id", "bad");
            EngineFixture.await("dead-id to dead-letter", Duration.ofSeconds(5), () ->
                engine.admin().find(dead.findId().orElseThrow()).map(v -> "dead_letter".equals(v.state())).orElse(false));

            // Coalesce on suspended and dead-letter leaves those rows untouched and queues fresh rows.
            Pushed afterSusp = engine.tasks().independently().coalesce(SYNC, "susp-id", "s2");
            Pushed afterDead = engine.tasks().independently().coalesce(SYNC, "dead-id", "good");
            assertThat(afterSusp.status()).isEqualTo(Pushed.Status.QUEUED);
            assertThat(afterSusp.id()).isNotEqualTo(suspended.id());
            assertThat(afterDead.status()).isEqualTo(Pushed.Status.QUEUED);
            assertThat(afterDead.id()).isNotEqualTo(dead.id());
            EngineFixture.await("fresh tasks to finish", Duration.ofSeconds(5), () -> ran.contains("susp-id:s2") && ran.contains("dead-id:good"));
            assertThat(engine.admin().find(suspended.findId().orElseThrow()).orElseThrow().state()).isEqualTo("suspended");
            assertThat(engine.admin().find(dead.findId().orElseThrow()).orElseThrow().state()).isEqualTo("dead_letter");

            // Active task is untouched; coalesce queues a follow-up that runs right after active completes.
            Pushed active = engine.tasks().independently().coalesce(SYNC, "active-id", "v1");
            assertThat(inHandler.await(5, TimeUnit.SECONDS)).isTrue();
            Pushed followUp1 = engine.tasks().independently().coalesce(SYNC, "active-id", "v2");
            Pushed followUp2 = engine.tasks().independently().coalesce(SYNC, "active-id", "v3");
            assertThat(followUp1.status()).isEqualTo(Pushed.Status.QUEUED);
            assertThat(followUp1.id()).isNotEqualTo(active.id());
            assertThat(followUp2.status()).isEqualTo(Pushed.Status.COALESCED);
            assertThat(followUp2.id()).isEqualTo(followUp1.id());
            assertThat(ran).doesNotContain("active-id:v2", "active-id:v3");

            releaseHandler.countDown();
            EngineFixture.await("follow-up to run", Duration.ofSeconds(5), () -> ran.contains("active-id:v3"));
            assertThat(ran).contains("active-id:v1", "active-id:v3").doesNotContain("active-id:v2");
        } finally {
            engine.close();
        }
    }

    @Test
    void merge_single_batch_folding_hooks_transactions_and_rollback_on_merger_failure() throws Exception {
        JdbcTransactions transactions = new JdbcTransactions(fixture.database.dataSource());
        List<String> hookSaw = new CopyOnWriteArrayList<>();
        Extension recordingHook = Extension.of("record-hook", context -> context.pushHook(push -> {
            hookSaw.add(push.topic().name() + ":" + push.tasks().size());
            if (push.tasks().stream().anyMatch(c -> "refused".equals(c.identifier()))) {
                throw new IllegalArgumentException("hook refused");
            }
        }));
        TaskEngine engine = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .transactions(transactions)
            .codec(Integer.class, INT_CODEC)
            .extension(recordingHook)
            .configure(tasks -> tasks.eachTask(COUNTER, task -> { }))
            .build();
        try {
            engine.prepare();

            // Batch with repeated identifiers folds cleanly in input order when nothing is waiting.
            List<Pushed> initial = engine.tasks().independently().merge(COUNTER, List.of(
                Creation.of("a", 10).withHeader("h1", "1"),
                Creation.of("b", 5),
                Creation.of("a", 20).withHeader("h2", "2")
            ), Integer::sum);
            assertThat(initial).extracting(Pushed::status).containsExactly(
                Pushed.Status.QUEUED, Pushed.Status.QUEUED, Pushed.Status.COALESCED);
            assertThat(initial.get(2).id()).isEqualTo(initial.get(0).id());
            TaskView aView = engine.admin().find(initial.get(0).findId().orElseThrow()).orElseThrow();
            assertThat(aView.payload()).isEqualTo("30");
            assertThat(aView.headers()).containsEntry("h1", "1").containsEntry("h2", "2");
            assertThat(engine.admin().find(initial.get(1).findId().orElseThrow()).orElseThrow().payload()).isEqualTo("5");
            assertThat(hookSaw).containsExactly("counter:3");

            // Subsequent merge in a bound transaction updates the waiting row in place; rollback undoes it.
            assertThatThrownBy(() -> transactions.inTransaction(connection -> {
                Pushed merged = engine.tasks().merge(COUNTER, "a", 100, Integer::sum);
                assertThat(merged.status()).isEqualTo(Pushed.Status.COALESCED);
                assertThat(merged.id()).isEqualTo(initial.get(0).id());
                throw new IllegalStateException("abort tx");
            })).hasMessage("abort tx");
            assertThat(engine.admin().find(initial.get(0).findId().orElseThrow()).orElseThrow().payload()).isEqualTo("30");

            // Explicit connection writer (on(connection)) merges transactionally too.
            try (Connection connection = fixture.database.dataSource().getConnection()) {
                connection.setAutoCommit(false);
                Pushed onConn = engine.tasks().on(connection).merge(COUNTER, "a", 7, Integer::sum);
                assertThat(onConn.status()).isEqualTo(Pushed.Status.COALESCED);
                connection.commit();
            }
            assertThat(engine.admin().find(initial.get(0).findId().orElseThrow()).orElseThrow().payload()).isEqualTo("37");

            // StoreTransaction writer (in(StoreTransaction)) merges inside the store transaction.
            try (StoreTransaction tx = engine.store().begin()) {
                Pushed inTx = engine.defaultTasks().in(tx).merge(COUNTER, "b", 15, Integer::sum);
                assertThat(inTx.status()).isEqualTo(Pushed.Status.COALESCED);
                tx.commit();
            }
            assertThat(engine.admin().find(initial.get(1).findId().orElseThrow()).orElseThrow().payload()).isEqualTo("20");

            // If merger throws, zero mutation occurs and transaction rolls back cleanly.
            assertThatThrownBy(() -> engine.tasks().independently().merge(COUNTER, List.of(
                Creation.of("b", 99),
                Creation.of("a", 1)
            ), (existing, incoming) -> {
                if (existing == 37) {
                    throw new IllegalStateException("merger boom");
                }
                return existing + incoming;
            })).hasMessage("merger boom");
            assertThat(engine.admin().find(initial.get(0).findId().orElseThrow()).orElseThrow().payload()).isEqualTo("37");
            assertThat(engine.admin().find(initial.get(1).findId().orElseThrow()).orElseThrow().payload()).isEqualTo("20");

            // Push hook refusal prevents any writes.
            assertThatThrownBy(() -> engine.tasks().independently().coalesce(COUNTER, "refused", 1))
                .hasMessage("hook refused");
            assertThat(fixture.count("SELECT count(*) FROM pgtasks.task WHERE identifier = 'refused'")).isZero();
            assertThat(fixture.count("SELECT count(*) FROM pgtasks.task WHERE outcome = 'redundant'")).isZero();
        } finally {
            engine.close();
        }
    }

    @Test
    void fifty_concurrent_merges_while_active_never_lose_updates_and_run_one_follow_up() throws Exception {
        CountDownLatch activeStarted = new CountDownLatch(1);
        CountDownLatch allowActiveFinish = new CountDownLatch(1);
        List<Integer> processed = new CopyOnWriteArrayList<>();

        TaskEngine engine = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .node("worker")
            .codec(Integer.class, INT_CODEC)
            .configure(tasks -> tasks.topic(COUNTER, batch -> batch.decide(task -> {
                int value = task.payload();
                if (value == 0) {
                    activeStarted.countDown();
                    try {
                        allowActiveFinish.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                processed.add(value);
                return Decision.success();
            }), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER).concurrency(4)))
            .build();
        try {
            engine.start();
            engine.tasks().independently().coalesce(COUNTER, "hot-entity", 0);
            assertThat(activeStarted.await(5, TimeUnit.SECONDS)).as("initial task is active").isTrue();

            int producers = 50;
            CountDownLatch ready = new CountDownLatch(producers);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<Pushed>> futures = new ArrayList<>(producers);
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int i = 0; i < producers; i++) {
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        go.await(10, TimeUnit.SECONDS);
                        return engine.tasks().independently().merge(COUNTER, "hot-entity", 1, Integer::sum);
                    }));
                }
                assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
                go.countDown();
                int queuedCount = 0;
                int coalescedCount = 0;
                for (Future<Pushed> future : futures) {
                    Pushed result = future.get(15, TimeUnit.SECONDS);
                    if (result.status() == Pushed.Status.QUEUED) {
                        queuedCount++;
                    } else if (result.status() == Pushed.Status.COALESCED) {
                        coalescedCount++;
                    }
                }
                assertThat(queuedCount).as("exactly one follow-up row created").isEqualTo(1);
                assertThat(coalescedCount).as("the other 49 merged into it").isEqualTo(producers - 1);
            }

            allowActiveFinish.countDown();
            EngineFixture.await("follow-up task to execute", Duration.ofSeconds(10), () -> processed.size() == 2);
            fixture.awaitQueueEmpty(Duration.ofSeconds(5));

            assertThat(processed).containsExactly(0, 50);
            assertThat(fixture.count("SELECT count(*) FROM pgtasks.task WHERE outcome = 'redundant'")).isZero();
        } finally {
            engine.close();
        }
    }

    @Test
    void stale_worker_fence_expiry_cannot_corrupt_coalesced_follow_up() throws Exception {
        CountDownLatch nodeAStarted = new CountDownLatch(1);
        CountDownLatch nodeAUnblocked = new CountDownLatch(1);
        List<String> nodeBProcessed = new CopyOnWriteArrayList<>();

        TaskEngine nodeA = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .node("node-a")
            .heartbeat(Duration.ofMillis(100), Duration.ofSeconds(2))
            .configure(tasks -> tasks.topic(SYNC, batch -> batch.decide(task -> {
                nodeAStarted.countDown();
                // A stale handler that ignores every interrupt until released, so its task stays
                // claimed and only expiry hands it to node B. Catching one interrupt and waiting
                // again isn't enough: the fence interrupts more than once, and when the interrupts
                // land together the handler returned early, node A handed the task back, and the
                // test passed without expiry or, on a slow runner, timed out behind a 30 s backoff.
                boolean interrupted = false;
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (nodeAUnblocked.getCount() > 0 && System.nanoTime() < until) {
                    try {
                        nodeAUnblocked.await(until - System.nanoTime(), TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
                return Decision.success("stale-a");
            }), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER).keepLastOutput(true)))
            // The expired task is ready again at once, not after the default 30 s backoff.
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.expiries(3, Duration.ZERO)))
            .build();
        TaskEngine nodeB = TaskEngine.builder()
            .dataSource(fixture.database.dataSource())
            .node("node-b")
            .heartbeat(Duration.ofMillis(100), Duration.ofSeconds(2))
            .configure(tasks -> tasks.topic(SYNC, batch -> batch.decide(task -> {
                nodeBProcessed.add(task.payload() + "|prev=" + task.findPreviousOutput().orElse("none"));
                return Decision.success("from-b:" + task.payload());
            }), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER).keepLastOutput(true)))
            .globals(globals -> globals.housekeeping(housekeeping -> housekeeping.expiries(3, Duration.ZERO)))
            .build();
        try {
            nodeA.start();
            Pushed first = nodeA.tasks().independently().coalesce(SYNC, "e1", "v1");
            assertThat(nodeAStarted.await(5, TimeUnit.SECONDS)).isTrue();

            // Coalesce follow-up work while node A holds the first task active.
            Pushed followUp = nodeA.tasks().independently().coalesce(SYNC, "e1", "v2");
            Pushed followUpUpdated = nodeA.tasks().independently().coalesce(SYNC, "e1", "v3");
            assertThat(followUp.status()).isEqualTo(Pushed.Status.QUEUED);
            assertThat(followUpUpdated.status()).isEqualTo(Pushed.Status.COALESCED);
            assertThat(followUpUpdated.id()).isEqualTo(followUp.id());

            nodeB.start();

            // Block node A's heartbeat so node A expires and node B takes over both tasks.
            try (Connection lock = fixture.database.connect()) {
                lock.setAutoCommit(false);
                try (PreparedStatement statement = lock.prepareStatement("SELECT 1 FROM pgtasks.node WHERE id = ? FOR NO KEY UPDATE")) {
                    statement.setInt(1, nodeA.nodeId());
                    statement.executeQuery().close();
                }
                EngineFixture.await("node B to process expired task and coalesced follow-up", Duration.ofSeconds(10),
                    () -> nodeBProcessed.size() == 2);
                fixture.awaitQueueEmpty(Duration.ofSeconds(5));
                // Now let stale node A return and attempt its fenced completion.
                nodeAUnblocked.countDown();
                lock.rollback();
            }

            // Verify node A's stale completion never corrupted the follow-up or identifier_state.
            assertThat(nodeBProcessed).containsExactly("v1|prev=none", "v3|prev=from-b:v1");
            assertThat(nodeB.admin().find(first.findId().orElseThrow()).orElseThrow().output()).isEqualTo("from-b:v1");
            assertThat(nodeB.admin().find(followUp.findId().orElseThrow()).orElseThrow().output()).isEqualTo("from-b:v3");

            // A subsequent task sees node B's output, never node A's stale output.
            nodeB.tasks().independently().coalesce(SYNC, "e1", "v4");
            EngineFixture.await("third task on node B", Duration.ofSeconds(5), () -> nodeBProcessed.size() == 3);
            assertThat(nodeBProcessed.get(2)).isEqualTo("v4|prev=from-b:v3");
        } finally {
            nodeAUnblocked.countDown();
            nodeA.close();
            nodeB.close();
        }
    }

    @Test
    void keep_last_output_end_to_end_with_task_tester_on_postgres_and_memory() throws Exception {
        TopicRef<String> kept = TopicRef.of("kept", String.class);
        TopicRef<String> plain = TopicRef.of("plain", String.class);

        for (TaskStore store : List.of(
            new InMemoryTaskStore(ManualClock.startingNow()),
            new io.github.khopland.pgtasks.postgres.PostgresTaskStore(fixture.database.dataSource())
        )) {
            List<Optional<String>> keptPrevious = new CopyOnWriteArrayList<>();
            List<Optional<String>> plainPrevious = new CopyOnWriteArrayList<>();
            AtomicReference<LocalTransactions> localTx = new AtomicReference<>();
            TaskEngineBuilder builder = TaskEngine.builder()
                .store(store)
                .node("test-node")
                .overrides(Map.of("topics.kept.keep-last-output", "true"))
                .configure(tasks -> tasks
                    .topic(kept, batch -> batch.decide(task -> {
                        keptPrevious.add(task.findPreviousOutput());
                        return Decision.success(task.payload());
                    }), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER))
                    .topic(plain, batch -> batch.decide(task -> {
                        plainPrevious.add(task.findPreviousOutput());
                        return Decision.success(task.payload());
                    }), options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER)));
            if (store instanceof InMemoryTaskStore) {
                LocalTransactions tx = new LocalTransactions();
                localTx.set(tx);
                builder.transactions(tx);
            }
            try (TaskEngine engine = builder.build()) {
                EffectiveSettings keptSettings = engine.effectiveSettings().stream()
                    .filter(s -> s.topic().equals("kept")).findFirst().orElseThrow();
                EffectiveSettings plainSettings = engine.effectiveSettings().stream()
                    .filter(s -> s.topic().equals("plain")).findFirst().orElseThrow();
                assertThat(keptSettings.get("keep-last-output")).isEqualTo(new EffectiveSettings.Setting("true", Source.OVERRIDE));
                assertThat(plainSettings.get("keep-last-output")).isEqualTo(new EffectiveSettings.Setting("false", Source.DEFAULT));

                TaskTester tester = TaskTester.of(engine);
                engine.start();

                engine.tasks().independently().coalesce(kept, "id-1", "v1");
                tester.drain(kept);
                engine.tasks().independently().coalesce(kept, "id-1", "v2");
                tester.drain(kept);
                engine.tasks().independently().coalesce(kept, "id-2", "other-v1");
                tester.drain(kept);

                assertThat(keptPrevious).containsExactly(Optional.empty(), Optional.of("v1"), Optional.empty());

                // Also verify bound LocalTransactions on InMemoryTaskStore holds coalesce/merge until commit.
                if (localTx.get() != null) {
                    Pushed pending = localTx.get().inTransaction(() -> engine.tasks().merge(kept, "id-1", "v3", (a, b) -> a + "+" + b));
                    assertThat(pending.status()).isEqualTo(Pushed.Status.PENDING);
                    tester.drain(kept);
                    assertThat(keptPrevious).containsExactly(Optional.empty(), Optional.of("v1"), Optional.empty(), Optional.of("v2"));
                }

                // Topic without keepLastOutput always receives empty previousOutput.
                engine.tasks().independently().coalesce(plain, "id-1", "v1");
                tester.drain(plain);
                engine.tasks().independently().coalesce(plain, "id-1", "v2");
                tester.drain(plain);
                assertThat(plainPrevious).containsExactly(Optional.empty(), Optional.empty());
            }
        }
    }

    @Test
    void keep_last_output_option_can_be_configured_in_code_and_invalid_override_fails_build() {
        TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .configure(tasks -> tasks.eachTask(SYNC, task -> { }, options -> options.keepLastOutput(true)))
            .build();
        try {
            EffectiveSettings settings = engine.effectiveSettings().getFirst();
            assertThat(settings.get("keep-last-output")).isEqualTo(new EffectiveSettings.Setting("true", Source.TOPIC));
        } finally {
            engine.close();
        }

        assertThatThrownBy(() -> TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .overrides(Map.of("topics.sync.keep-last-output", "maybe"))
            .configure(tasks -> tasks.eachTask(SYNC, task -> { }))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("keep-last-output")
            .hasMessageContaining("true or false");
    }

    @Test
    void versioned_codec_receives_stored_payload_type_on_merge_and_execution() {
        InMemoryTaskStore store = new InMemoryTaskStore();
        TopicRef<String> versioned = TopicRef.of("versioned", String.class);
        io.github.khopland.pgtasks.PayloadCodec<String> v1Codec = new io.github.khopland.pgtasks.PayloadCodec<>() {
            @Override
            public String encode(String payload) {
                return payload;
            }

            @Override
            public String decode(String data) {
                throw new AssertionError("expected 2-arg decode(data, payloadType)");
            }

            @Override
            public String decode(String data, String payloadType) {
                return payloadType + ":" + data;
            }

            @Override
            public String type() {
                return "schema/v1";
            }
        };
        io.github.khopland.pgtasks.PayloadCodec<String> v2Codec = new io.github.khopland.pgtasks.PayloadCodec<>() {
            @Override
            public String encode(String payload) {
                return payload;
            }

            @Override
            public String decode(String data) {
                throw new AssertionError("expected 2-arg decode(data, payloadType)");
            }

            @Override
            public String decode(String data, String payloadType) {
                return ("schema/v1".equals(payloadType) ? "migrated-v1:" : payloadType + ":") + data;
            }

            @Override
            public String type() {
                return "schema/v2";
            }
        };

        // Producer on v1 prepares the topic (without starting workers) and pushes two waiting tasks before upgrade to v2.
        try (TaskEngine v1Engine = TaskEngine.builder()
            .store(store)
            .codec(String.class, v1Codec)
            .configure(tasks -> tasks.eachTask(versioned, task -> { }))
            .build()) {
            v1Engine.prepare();
            v1Engine.tasks().independently().push(versioned, "plain", "old-body");
            v1Engine.tasks().independently().push(versioned, "merged", "part-a");
        }

        List<String> handled = new CopyOnWriteArrayList<>();
        try (TaskEngine v2Engine = TaskEngine.builder()
            .store(store)
            .codec(String.class, v2Codec)
            .configure(tasks -> tasks.eachTask(versioned, task -> handled.add(task.identifier() + "=" + task.payload())))
            .build()) {
            // Merge decodes the existing v1 payload using its stored payload_type ("schema/v1") before merging!
            v2Engine.tasks().independently().merge(versioned, "merged", "part-b", (a, b) -> a + "+" + b);
            v2Engine.start();
            TaskTester.of(v2Engine).drain(versioned);
        }

        assertThat(handled).containsExactlyInAnyOrder(
            "plain=migrated-v1:old-body",
            "merged=schema/v2:migrated-v1:part-a+part-b"
        );
    }

    @Test
    void last_output_retention_prunes_stale_identifier_state_and_admin_can_purge_manually() {
        ManualClock clock = new ManualClock(Instant.parse("2026-06-01T00:00:00Z"));
        InMemoryTaskStore store = new InMemoryTaskStore(clock);
        TopicRef<String> kept = TopicRef.of("kept-ttl", String.class);
        List<String> seen = new CopyOnWriteArrayList<>();

        try (TaskEngine engine = TaskEngine.builder()
            .store(store)
            .overrides(Map.of("topics.kept-ttl.last-output-retention", "2h"))
            .configure(tasks -> tasks.topic(kept, batch -> batch.decide(task -> {
                seen.add(task.payload() + "|prev=" + task.findPreviousOutput().orElse("none"));
                return Decision.success(task.payload());
            }), options -> options.keepLastOutput(true)))
            .build()) {

            EffectiveSettings settings = engine.effectiveSettings().getFirst();
            assertThat(settings.get("last-output-retention"))
                .isEqualTo(new EffectiveSettings.Setting("PT2H", Source.OVERRIDE));

            TaskTester tester = TaskTester.of(engine);
            engine.start();

            engine.tasks().independently().push(kept, "id-old", "v1");
            tester.drain(kept);

            tester.advance(Duration.ofHours(1));
            engine.tasks().independently().push(kept, "id-fresh", "f1");
            tester.drain(kept);

            // Advance another 90 minutes: id-old is 2h30m old (past 2h TTL), id-fresh is 1h30m old.
            tester.advance(Duration.ofMinutes(90));

            engine.tasks().independently().push(kept, "id-old", "v2");
            engine.tasks().independently().push(kept, "id-fresh", "f2");
            tester.drain(kept);

            assertThat(seen.subList(0, 2)).containsExactly("v1|prev=none", "f1|prev=none");
            // Two identifiers, so they may run in either order.
            assertThat(seen.subList(2, 4)).containsExactlyInAnyOrder(
                "v2|prev=none",        // id-old was pruned by housekeeping
                "f2|prev=f1"           // id-fresh survived
            );

            // Admin manual purge removes both entries before a future cutoff.
            assertThat(engine.admin().purgeIdentifierState("kept-ttl", clock.instant().plusSeconds(1))).isEqualTo(2);
            engine.tasks().independently().push(kept, "id-fresh", "f3");
            tester.drain(kept);
            assertThat(seen.getLast()).isEqualTo("f3|prev=none");
        }

        // Retention.none() / "none" is rejected with a clear message.
        assertThatThrownBy(() -> TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .overrides(Map.of("topics.sync.last-output-retention", "none"))
            .configure(tasks -> tasks.eachTask(SYNC, task -> { }))
            .build())
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("last-output-retention")
            .hasMessageContaining("keepLastOutput(false)");
    }
}
