package io.github.khopland.pgtasks.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import javax.sql.DataSource;

import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.junit.StoreKind;
import io.github.khopland.pgtasks.postgres.PostgresTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs started, replayed, failed, crashed and fenced, in memory and on Postgres. */
class FlowsTest {

    record Order(String id, int amount) {
    }

    record Receipt(String order, String payment, int total) {
    }

    static final WorkflowRef<Order, Receipt> ORDER = WorkflowRef.of("order", Order.class, Receipt.class);

    private final List<TaskEngine> engines = new ArrayList<>();
    private boolean manualClock;
    /** How often each step's work ran, by {@code <run key>/<step>}. */
    private final Map<String, AtomicInteger> ran = new ConcurrentHashMap<>();

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private TaskEngine start(TaskStore store, Flows flows) {
        manualClock = store.clock() instanceof ManualClock;
        TaskEngine engine = TaskEngine.builder()
            .store(store)
            .node("node-" + engines.size())
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .extension(flows)
            .build()
            .start();
        engines.add(engine);
        return engine;
    }

    private int count(String run, String step) {
        return ran.computeIfAbsent(run + "/" + step, ignored -> new AtomicInteger()).incrementAndGet();
    }

    private int ranTimes(String run, String step) {
        AtomicInteger times = ran.get(run + "/" + step);
        return times == null ? 0 : times.get();
    }

    /** Three steps: reserve, charge (with an idempotency key), and a total. */
    private Workflow<Order, Receipt> orderFlow() {
        return (flow, order) -> {
            String reservation = flow.step("reserve", () -> {
                count(flow.runKey(), "reserve");
                return "res-" + order.id();
            });
            String payment = flow.call("charge", key -> {
                count(flow.runKey(), "charge");
                return "pay:" + key;
            });
            int total = flow.step("total", () -> {
                count(flow.runKey(), "total");
                return order.amount() * 2;
            });
            return new Receipt(reservation, payment, total);
        };
    }

    /** Waits for a condition, moving a manual clock on as real time passes, so retries come due. */
    private void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
            if (manualClock && !engines.isEmpty()) {
                TaskTester.of(engines).advance(Duration.ofMillis(500));
            }
        }
    }

    private void awaitFinished(RunHandle<?> run) throws InterruptedException {
        await(run + " to finish", () -> run.view().map(view -> view.status().finished()).orElse(false));
    }

    @EveryStore
    void a_run_journals_each_step_and_returns_its_output(TaskStore store) throws Exception {
        Flows flows = Flows.of(Flows.register(ORDER, orderFlow()));
        start(store, flows);

        RunHandle<Receipt> run = flows.independently().start(ORDER, "o-1", new Order("o-1", 21));
        Receipt receipt = run.await(Duration.ofSeconds(30));

        assertThat(receipt).isEqualTo(new Receipt("res-o-1", "pay:order/o-1/2", 42));
        RunView view = run.view().orElseThrow();
        assertThat(view.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(view.activation()).isEqualTo(1);
        assertThat(view.journalLength()).isEqualTo(3);
        assertThat(view.finishedAt()).isNotNull();
        assertThat(flows.journal(view.runId())).extracting(EventView::seq, EventView::kind, EventView::name, EventView::result)
            .containsExactly(
                org.assertj.core.groups.Tuple.tuple("1", "step", "reserve", "res-o-1"),
                org.assertj.core.groups.Tuple.tuple("2", "step", "charge", "pay:order/o-1/2"),
                org.assertj.core.groups.Tuple.tuple("3", "step", "total", "42"));
        assertThat(flows.runs(RunQuery.of(ORDER).withStatus(RunStatus.COMPLETED), 10)).extracting(RunView::runKey).containsExactly("o-1");
    }

    @EveryStore
    void starting_a_key_again_returns_its_run_and_starts_nothing(TaskStore store) throws Exception {
        Flows flows = Flows.of(Flows.register(ORDER, orderFlow()));
        start(store, flows);

        RunHandle<Receipt> first = flows.independently().start(ORDER, "o-1", new Order("o-1", 1));
        RunHandle<Receipt> second = flows.independently().start(ORDER, "o-1", new Order("o-1", 99));
        assertThat(second.await(Duration.ofSeconds(30))).isEqualTo(first.await(Duration.ofSeconds(30)));
        assertThat(first.await(Duration.ofSeconds(1)).total()).isEqualTo(2);

        flows.independently().start(ORDER, "o-1", new Order("o-1", 7));
        TaskTester.of(engines).drain(Flows.topic(ORDER));
        assertThat(flows.runs(RunQuery.all(), 10)).hasSize(1);
        assertThat(ranTimes("o-1", "total")).isOne();
    }

    @EveryStore
    void a_step_is_tried_again_and_its_last_failure_is_thrown_into_the_workflow(TaskStore store) throws Exception {
        WorkflowRef<Order, String> flaky = WorkflowRef.of("flaky", Order.class, String.class);
        Flows flows = Flows.of(Flows.register(flaky, (flow, order) -> {
            String second = flow.step("second time lucky", StepOptions.DEFAULT.backoff(Duration.ZERO, Duration.ZERO), () -> {
                if (count(flow.runKey(), "lucky") < 2) {
                    throw new IllegalStateException("not yet");
                }
                return "lucky";
            });
            try {
                flow.step("never", StepOptions.DEFAULT.attempts(2).backoff(Duration.ZERO, Duration.ZERO), () -> {
                    count(flow.runKey(), "never");
                    throw new IllegalArgumentException("no " + order.id());
                });
                return "unreachable";
            } catch (StepFailedException e) {
                return second + ", then " + e.step() + " failed with " + e.errorType() + " after " + e.attempts();
            }
        }));
        start(store, flows);

        RunHandle<String> run = flows.independently().start(flaky, "o-1", new Order("o-1", 1));

        assertThat(run.await(Duration.ofSeconds(30))).isEqualTo("lucky, then never failed with java.lang.IllegalArgumentException after 2");
        assertThat(ranTimes("o-1", "never")).isEqualTo(2);
        List<EventView> journal = flows.journal(run.view().orElseThrow().runId());
        assertThat(journal.get(0).attempts()).isEqualTo(2);
        assertThat(journal.get(1).failed()).isTrue();
        assertThat(journal.get(1).error()).isEqualTo("no o-1");
    }

    @EveryStore
    void a_workflow_that_throws_fails_its_run_and_its_driver_task_succeeds(TaskStore store) throws Exception {
        WorkflowRef<Order, String> failing = WorkflowRef.of("failing", Order.class, String.class);
        Flows flows = Flows.of(Flows.register(failing, (flow, order) -> {
            flow.step("charge", StepOptions.once(), () -> {
                throw new IllegalStateException("card declined");
            });
            return "unreachable";
        }));
        TaskEngine engine = start(store, flows);

        RunHandle<String> run = flows.independently().start(failing, "o-1", new Order("o-1", 1));

        assertThatThrownBy(() -> run.await(Duration.ofSeconds(30)))
            .isInstanceOf(RunFailedException.class)
            .hasMessageContaining("failed")
            .hasMessageContaining("card declined");
        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        assertThat(run.view().orElseThrow().error()).contains(StepFailedException.class.getName());
        TaskTester.of(engine).drain(Flows.topic(failing));
        assertThat(engine.admin().tasks(Flows.topic(failing).name(), TaskQuery.ALL, 10)).extracting(TaskView::queueState)
            .doesNotContain(QueueState.DEAD_LETTER);
    }

    @EveryStore
    void a_crash_after_any_checkpoint_resumes_from_the_journal(TaskStore store) throws Exception {
        Flows flows = Flows.of(Flows.register(ORDER, orderFlow()));
        start(store, flows);

        for (int checkpoint = 1; checkpoint <= 3; checkpoint++) {
            String key = "crash-" + checkpoint;
            flows.runner().crashAfter(ORDER.name(), key, checkpoint);
            RunHandle<Receipt> run = flows.independently().start(ORDER, key, new Order(key, 5));
            awaitFinished(run);

            assertThat(run.await(Duration.ofSeconds(1))).isEqualTo(new Receipt("res-" + key, "pay:order/" + key + "/2", 10));
            assertThat(run.view().orElseThrow().activation()).as("activated again after the crash").isEqualTo(2);
            assertThat(List.of(ranTimes(key, "reserve"), ranTimes(key, "charge"), ranTimes(key, "total")))
                .as("steps up to the crash ran once, the rest once after it").containsOnly(1);
        }
    }

    @EveryStore
    void times_ids_and_random_numbers_are_the_same_on_replay(TaskStore store) throws Exception {
        WorkflowRef<Order, String> values = WorkflowRef.of("values", Order.class, String.class);
        Flows flows = Flows.of(Flows.register(values, (flow, order) -> {
            String drawn = flow.now() + " " + flow.uuid() + " " + flow.random().nextLong();
            flow.step("after", () -> "done");
            return drawn;
        }));
        start(store, flows);

        flows.runner().crashAfter(values.name(), "o-1", 4);
        RunHandle<String> run = flows.independently().start(values, "o-1", new Order("o-1", 1));
        awaitFinished(run);

        RunView view = run.view().orElseThrow();
        assertThat(view.activation()).isEqualTo(2);
        List<EventView> journal = flows.journal(view.runId());
        assertThat(journal).extracting(EventView::kind).containsExactly("now", "uuid", "random", "step");
        long seed = Long.parseLong(journal.get(2).result());
        assertThat(run.await(Duration.ofSeconds(1)))
            .isEqualTo(journal.get(0).result() + " " + journal.get(1).result() + " " + new java.util.Random(seed).nextLong());
    }

    @EveryStore
    void code_that_no_longer_matches_its_journal_gets_the_run_stuck(TaskStore store) throws Exception {
        WorkflowRef<Order, String> changing = WorkflowRef.of("changing", Order.class, String.class);
        AtomicBoolean deployed = new AtomicBoolean();
        Flows flows = Flows.of(Flows.register(changing, (flow, order) -> {
            flow.step(deployed.get() ? "reserve-v2" : "reserve", () -> {
                deployed.set(true); // a deploy that renames the step, before the next activation
                return "reserved";
            });
            return flow.step("charge", () -> "charged");
        }));
        TaskEngine engine = start(store, flows);
        // The first activation dies after its first step.
        flows.runner().crashAfter(changing.name(), "o-1", 1);
        RunHandle<String> run = flows.independently().start(changing, "o-1", new Order("o-1", 1));

        await("the run stuck", () -> run.view().map(view -> view.status() == RunStatus.STUCK).orElse(false));
        assertThat(run.view().orElseThrow().error())
            .contains("Journal seq 1 is step 'reserve', but the code now calls step 'reserve-v2'");
        await("its driver task dead-lettered", () -> engine.admin().tasks(Flows.topic(changing).name(), TaskQuery.ALL, 10).stream()
            .anyMatch(task -> task.queueState() == QueueState.DEAD_LETTER));
    }

    @EveryStore
    void an_activation_that_lost_its_run_writes_nothing_more(TaskStore store) throws Exception {
        CountDownLatch inStep = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        WorkflowRef<Order, String> slow = WorkflowRef.of("slow", Order.class, String.class);
        Flows flows = Flows.of(Flows.register(slow, (flow, order) -> {
            String first = flow.step("first", () -> {
                if (count(flow.runKey(), "first") == 1) {
                    inStep.countDown();
                    release.await();
                }
                return "first@" + flow.activation();
            });
            return first + ", " + flow.step("second", () -> "second@" + flow.activation());
        }));
        start(store, flows);

        RunHandle<String> run = flows.independently().start(slow, "o-1", new Order("o-1", 1));
        assertThat(inStep.await(10, TimeUnit.SECONDS)).isTrue();
        // As if its claim went stale and another node's activation took the run over.
        FlowRunner runner = flows.runner();
        runner.context().transact("taking the run over", transaction ->
            runner.store().activate(transaction, slow.name(), "o-1", FlowRunner.ACTIVATABLE, runner.now()));
        release.countDown();

        awaitFinished(run);
        assertThat(run.await(Duration.ofSeconds(1))).as("the step ran again in the next activation, and was journaled once")
            .isEqualTo("first@3, second@3");
        assertThat(ranTimes("o-1", "first")).isEqualTo(2);
        assertThat(flows.journal(run.view().orElseThrow().runId())).extracting(EventView::seq).containsExactly("1", "2");
    }

    @EveryStore
    void a_run_started_in_a_transaction_exists_only_if_it_commits(TaskStore store, StoreKind kind) throws Exception {
        if (kind != StoreKind.POSTGRES) {
            return; // the in-memory store's own transactions are covered by independently()
        }
        Flows flows = Flows.of(Flows.register(ORDER, orderFlow()));
        start(store, flows);
        DataSource dataSource = ((PostgresTaskStore) store).dataSource();

        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            flows.on(connection).start(ORDER, "rolled-back", new Order("rolled-back", 1));
            connection.rollback();
            flows.on(connection).start(ORDER, "committed", new Order("committed", 2));
            connection.commit();
        }

        assertThat(flows.handle(ORDER, "committed").await(Duration.ofSeconds(30)).total()).isEqualTo(4);
        assertThat(flows.handle(ORDER, "rolled-back").view()).isEmpty();
        assertThat(ranTimes("rolled-back", "reserve")).isZero();
    }

    @EveryStore
    void a_transactional_step_commits_its_writes_once_with_its_checkpoint(TaskStore store, StoreKind kind) throws Exception {
        if (kind != StoreKind.POSTGRES) {
            return; // needs a store with a connection
        }
        DataSource dataSource = ((PostgresTaskStore) store).dataSource();
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE ledger (run_key text, entry text)");
        }
        WorkflowRef<Order, Integer> ledger = WorkflowRef.of("ledger", Order.class, Integer.class);
        Flows flows = Flows.of(Flows.register(ledger, (flow, order) -> {
            flow.transact("debit", StepOptions.DEFAULT.backoff(Duration.ZERO, Duration.ZERO), connection -> {
                insert(connection, flow.runKey(), "debit");
                if (count(flow.runKey(), "debit") == 1) {
                    throw new SQLException("lost the connection after writing"); // rolled back with the checkpoint
                }
                return null;
            });
            flow.transact("credit", connection -> insert(connection, flow.runKey(), "credit"));
            return flow.transact("count", connection -> entries(connection, flow.runKey()));
        }));
        start(store, flows);

        for (int checkpoint = 0; checkpoint <= 3; checkpoint++) {
            String key = "run-" + checkpoint;
            if (checkpoint > 0) {
                flows.runner().crashAfter(ledger.name(), key, checkpoint);
            }
            RunHandle<Integer> run = flows.independently().start(ledger, key, new Order(key, 1));
            assertThat(run.await(Duration.ofSeconds(30))).as("crash after checkpoint %d", checkpoint).isEqualTo(2);
            try (Connection connection = dataSource.getConnection()) {
                assertThat(entries(connection, key)).as("each write once, crash after checkpoint %d", checkpoint).isEqualTo(2);
            }
        }
    }

    private static int insert(Connection connection, String runKey, String entry) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("INSERT INTO ledger (run_key, entry) VALUES (?, ?)")) {
            statement.setString(1, runKey);
            statement.setString(2, entry);
            return statement.executeUpdate();
        }
    }

    private static int entries(Connection connection, String runKey) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT count(*) FROM ledger WHERE run_key = ?")) {
            statement.setString(1, runKey);
            try (ResultSet rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        }
    }
}
