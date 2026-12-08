package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What operators do to runs: retry, skip a compensation, terminate, the views, and the retention, in memory and on Postgres. */
class FlowOperationsTest {

    static final WorkflowRef<String, String> ORDER = WorkflowRef.of("order", String.class, String.class);
    static final SignalRef<String> GO = SignalRef.of("go", String.class);

    private final List<TaskEngine> engines = new ArrayList<>();
    private boolean manualClock;
    private final List<String> did = new CopyOnWriteArrayList<>();
    private final List<String> heard = new CopyOnWriteArrayList<>();
    private volatile boolean chargeFails;
    private volatile boolean refundFails;
    /** The code as deployed: a later version that added a step breaks the runs in flight. */
    private volatile boolean audits;

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private Workflow<String, String> order() {
        return (flow, input) -> {
            flow.step("reserve", () -> did.add("reserve"));
            flow.onFailure("reserve", () -> did.add("release"));
            if (audits) {
                flow.step("audit", () -> did.add("audit"));
            }
            flow.step("charge", StepOptions.once(), () -> {
                if (chargeFails) {
                    throw new IllegalStateException("card declined");
                }
                return did.add("charge");
            });
            flow.onFailure("charge", StepOptions.once(), () -> {
                if (refundFails) {
                    throw new IllegalStateException("the gateway refuses refunds");
                }
                return did.add("refund");
            });
            String go = flow.await(GO);
            if (go.equals("fail")) {
                throw new IllegalStateException("told to fail");
            }
            return "done " + go;
        };
    }

    private Flows start(TaskStore store, Map<String, String> overrides) {
        Flows flows = Flows.of(Flows.register(ORDER, order())).listener(new FlowListener() {
            @Override
            public void step(RunView run, EventView step) {
                heard.add(step.name() + (step.failed() ? " failed" : ""));
            }

            @Override
            public void settled(RunView run, RunStatus status, Instant at) {
                heard.add(status.stored());
            }
        });
        manualClock = store.clock() instanceof ManualClock;
        engines.add(TaskEngine.builder().store(store).node("node-0").codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .overrides(overrides).extension(flows).build().start());
        return flows;
    }

    private Flows start(TaskStore store) {
        return start(store, Map.of());
    }

    private void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + what);
            }
            Thread.sleep(20);
            if (manualClock) {
                TaskTester.of(engines).advance(Duration.ofMillis(100));
            }
        }
    }

    private RunView awaitStatus(RunHandle<?> run, RunStatus status) throws InterruptedException {
        await(run + " to be " + status, () -> run.view().map(view -> view.status() == status).orElse(false));
        return run.view().orElseThrow();
    }

    private OperatorView view(String name) {
        return engines.getFirst().operatorViews().stream().filter(view -> view.name().equals(name)).findFirst().orElseThrow();
    }

    private static OperatorView.Row row(OperatorView view, RunView run) {
        return view.rows().stream().filter(row -> row.key().equals(Long.toString(run.runId()))).findFirst().orElseThrow();
    }

    private static void perform(OperatorView view, String action, String key, Map<String, String> parameters) throws Exception {
        view.actions().stream().filter(each -> each.name().equals(action)).findFirst().orElseThrow().execute(key, parameters);
    }

    @EveryStore
    void a_failed_run_is_retried_from_the_step_that_failed(TaskStore store) throws Exception {
        chargeFails = true;
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        RunView failed = awaitStatus(run, RunStatus.FAILED);
        assertThat(failed.error()).contains("card declined");
        assertThat(did).containsExactly("reserve", "release");
        assertThat(heard).containsExactly("reserve", "charge failed", "compensating", "undo reserve", "failed");

        chargeFails = false;
        assertThat(flows.retry(failed.runId()).status()).isEqualTo(RunStatus.FAILED);
        awaitStatus(run, RunStatus.WAITING);
        assertThat(flows.journal(failed.runId())).extracting(event -> event.kind() + " " + event.name())
            .containsExactly("step reserve", "compensation reserve", "step charge", "compensation charge", "await go");
        flows.independently().signal(ORDER, "o-1", GO, "now");

        assertThat(awaitStatus(run, RunStatus.COMPLETED).output()).isEqualTo("done now");
        assertThat(did).as("reserve ran once").containsExactly("reserve", "release", "charge");
        assertThatThrownBy(() -> flows.retry(failed.runId())).isInstanceOf(IllegalStateException.class).hasMessageContaining("COMPLETED");
    }

    @EveryStore
    void a_failed_compensation_is_retried_or_skipped(TaskStore store) throws Exception {
        refundFails = true;
        Flows flows = start(store);
        RunHandle<String> retried = flows.independently().start(ORDER, "o-1", "o-1");
        RunHandle<String> skipped = flows.independently().start(ORDER, "o-2", "o-2");
        awaitStatus(retried, RunStatus.WAITING);
        awaitStatus(skipped, RunStatus.WAITING);
        flows.independently().signal(ORDER, "o-1", GO, "fail");
        flows.independently().signal(ORDER, "o-2", GO, "fail");
        RunView stuck = awaitStatus(retried, RunStatus.COMPENSATION_FAILED);
        RunView other = awaitStatus(skipped, RunStatus.COMPENSATION_FAILED);
        assertThat(flows.terminate(stuck.runId(), "x")).isPresent();
        // That one is over: the other two show what retry and skip do.
        RunHandle<String> third = flows.independently().start(ORDER, "o-3", "o-3");
        awaitStatus(third, RunStatus.WAITING);
        flows.independently().signal(ORDER, "o-3", GO, "fail");
        RunView third3 = awaitStatus(third, RunStatus.COMPENSATION_FAILED);
        did.clear();

        flows.skipCompensation(other.runId());
        RunView failed = awaitStatus(skipped, RunStatus.FAILED);
        assertThat(failed.error()).contains("told to fail").doesNotContain("refuses");
        assertThat(did).as("only the release ran").containsExactly("release");

        did.clear();
        refundFails = false;
        flows.retry(third3.runId());
        assertThat(awaitStatus(third, RunStatus.FAILED).error()).contains("told to fail");
        assertThat(did).containsExactly("refund", "release");
        assertThat(retried.view().orElseThrow().status()).isEqualTo(RunStatus.TERMINATED);
    }

    @EveryStore
    void a_stuck_run_is_retried_once_its_code_is_fixed_and_one_is_terminated(TaskStore store) throws Exception {
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        RunHandle<String> other = flows.independently().start(ORDER, "o-2", "o-2");
        awaitStatus(run, RunStatus.WAITING);
        awaitStatus(other, RunStatus.WAITING);

        audits = true;
        flows.independently().signal(ORDER, "o-1", GO, "now");
        RunView stuck = awaitStatus(run, RunStatus.STUCK);
        TaskEngine engine = engines.getFirst();
        String topic = Flows.topic(ORDER).name();
        await("the driver task to be dead-lettered", () -> !engine.admin().deadLetters(topic, TaskQuery.ALL, 10).isEmpty());
        assertThat(view("flows").topic(topic)).isEqualTo(OperatorView.TopicState.of("1 stuck"));
        assertThat(row(view("flow-runs"), stuck).actions()).containsExactly("signal", "cancel", "terminate", "retry");

        audits = false;
        perform(view("flow-runs"), "retry", Long.toString(stuck.runId()), Map.of());
        assertThat(awaitStatus(run, RunStatus.COMPLETED).output()).isEqualTo("done now");
        assertThat(engine.admin().deadLetters(topic, TaskQuery.ALL, 10)).as("replaced by the retry's driver task").isEmpty();
        assertThat(view("flows").topic(topic)).isNull();

        RunView waiting = other.view().orElseThrow();
        perform(view("flow-runs"), "terminate", Long.toString(waiting.runId()), Map.of("reason", "duplicate order"));
        RunView terminated = awaitStatus(other, RunStatus.TERMINATED);
        assertThat(terminated.error()).isEqualTo("Terminated by an operator: duplicate order");
        assertThat(flows.terminate(waiting.runId(), "again")).isEmpty();
    }

    @EveryStore
    void operators_open_runs_with_their_journals_and_signal_them_from_the_views(TaskStore store) throws Exception {
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        RunView waiting = awaitStatus(run, RunStatus.WAITING);

        OperatorView.Row listed = row(view("flow-runs"), waiting);
        assertThat(listed.values()).containsEntry("workflow", "order").containsEntry("key", "o-1").containsEntry("status", "waiting")
            .containsEntry("waiting", "signal 'go'");
        assertThat(view("flows").rows()).singleElement().satisfies(row -> assertThat(row.values()).containsEntry("waiting", 1L)
            .containsEntry("topic", "flow.order"));

        String key = Long.toString(waiting.runId());
        OperatorView runs = view("flow-runs");
        assertThat(runs.hasDetail()).isTrue();
        OperatorView.Detail detail = runs.detail(key).orElseThrow();
        assertThat(detail.title()).isEqualTo("Run " + key);
        assertThat(detail.values()).containsEntry("workflow", "order").containsEntry("key", "o-1").containsEntry("status", "waiting")
            .containsEntry("input", "o-1");
        assertThat(detail.fields()).filteredOn(OperatorView.Column::showsPayload).extracting(OperatorView.Column::key)
            .containsExactly("input", "output", "error");
        assertThat(detail.actions()).containsExactly("signal", "cancel", "terminate");
        assertThat(detail.tables()).extracting(OperatorView.Table::name).containsExactly("journal", "tasks");
        assertThat(detail.tables().getFirst().rows()).extracting(row -> row.values().get("kind"))
            .containsExactly("step", "compensation", "step", "compensation", "await");
        assertThat(detail.tables().get(1).rows()).as("the driver task that waits for the signal").singleElement()
            .satisfies(row -> assertThat(row.values()).containsEntry("state", "succeeded").containsKey("task"));
        assertThat(runs.detail("order/o-1")).as("by workflow and key").contains(detail);
        assertThat(runs.detail("order/nobody")).isEmpty();
        assertThat(runs.detail("999999")).isEmpty();

        assertThatThrownBy(() -> perform(runs, "signal", key, Map.of("name", "no such name!", "payload", "1")))
            .isInstanceOf(IllegalArgumentException.class);
        perform(runs, "signal", "order/o-1", Map.of("name", "go", "payload", "by hand"));
        assertThat(awaitStatus(run, RunStatus.COMPLETED).output()).isEqualTo("done by hand");

        assertThat(view("flows").rows()).singleElement().satisfies(row -> {
            assertThat(row.values()).containsEntry("day-completed", 1L).containsEntry("day-failed", 0L);
            assertThat((List<?>) row.values().get("hourly")).hasSize(24).last().isEqualTo(1L);
        });
        assertThat(runs.detail(key).orElseThrow().actions()).as("a completed run").isEmpty();
    }

    @EveryStore
    void finished_runs_are_deleted_after_their_workflows_retention(TaskStore store) throws Exception {
        Flows flows = start(store, Map.of("topics.flow.order.flow.retention", "1s"));
        RunHandle<String> done = flows.independently().start(ORDER, "o-1", "o-1");
        RunHandle<String> open = flows.independently().start(ORDER, "o-2", "o-2");
        awaitStatus(done, RunStatus.WAITING);
        awaitStatus(open, RunStatus.WAITING);
        flows.independently().signal(ORDER, "o-1", GO, "now");
        RunView finished = awaitStatus(done, RunStatus.COMPLETED);

        flows.retain();
        assertThat(done.view()).as("not a second old yet").isPresent();
        await("the run to pass its retention", () -> {
            flows.retain();
            return done.view().isEmpty();
        });
        assertThat(flows.journal(finished.runId())).isEmpty();
        assertThat(open.view()).as("unfinished").isPresent();
    }
}
