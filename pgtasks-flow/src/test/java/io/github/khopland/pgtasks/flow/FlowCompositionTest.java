package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** The order saga: children, compensation and cancellation, in memory and on Postgres. */
class FlowCompositionTest {

    record Decision(String by, boolean approved) {
    }

    static final SignalRef<Decision> APPROVAL = SignalRef.of("approval", Decision.class);
    static final WorkflowRef<String, String> ORDER = WorkflowRef.of("order", String.class, String.class);
    static final WorkflowRef<String, String> SHIP = WorkflowRef.of("ship", String.class, String.class);

    private final List<TaskEngine> engines = new ArrayList<>();
    private boolean manualClock;
    /** What the saga's steps and compensations did, in order. */
    private final List<String> did = new CopyOnWriteArrayList<>();
    /** Holds the refund back while set, so a test can act during the compensation. */
    private volatile CountDownLatch refundHeld = new CountDownLatch(0);
    private final CountDownLatch inRefund = new CountDownLatch(1);
    private volatile boolean refundFails;

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    /** Reserve, charge, await approval, ship as a child; release and refund if it fails or is cancelled. */
    private Workflow<String, String> saga() {
        return (flow, order) -> {
            flow.step("reserve", () -> did.add("reserve"));
            flow.onFailure("reserve", () -> did.add("release"));
            flow.call("charge", key -> did.add("charge"));
            flow.onFailure("charge", StepOptions.once(), () -> {
                inRefund.countDown();
                refundHeld.await(10, TimeUnit.SECONDS);
                if (refundFails) {
                    throw new IllegalStateException("the gateway refuses refunds");
                }
                return did.add("refund");
            });
            Decision decision = flow.await(APPROVAL);
            if (!decision.approved()) {
                throw new IllegalStateException("rejected by " + decision.by());
            }
            return "shipped " + flow.child(SHIP, order, order);
        };
    }

    /** Labels the parcel, or waits for a signal that never comes when told to hang. */
    private Workflow<String, String> ship() {
        return (flow, order) -> {
            if (order.startsWith("hang")) {
                flow.await(APPROVAL);
            }
            if (order.startsWith("bad")) {
                throw new IllegalArgumentException("no address for " + order);
            }
            flow.publish("progress", "labelled");
            return flow.step("label", () -> "label-" + order);
        };
    }

    private Flows start(TaskStore store) {
        Flows flows = Flows.of(Flows.register(ORDER, saga()), Flows.register(SHIP, ship()));
        manualClock = store.clock() instanceof ManualClock;
        engines.add(TaskEngine.builder().store(store).node("node-0").codecs(new JacksonPayloadCodecs(JsonMapper.builder().build()))
            .extension(flows).build().start());
        return flows;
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

    private static List<String> steps(Flows flows, RunView run) {
        return flows.journal(run.runId()).stream().filter(event -> event.kind().equals("step")).map(EventView::name).toList();
    }

    @EveryStore
    void an_approved_order_ships_through_a_child_run(TaskStore store) throws Exception {
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().signal(ORDER, "o-1", APPROVAL, new Decision("ana", true));

        RunView done = awaitStatus(run, RunStatus.COMPLETED);
        assertThat(done.output()).isEqualTo("shipped label-o-1");
        assertThat(did).containsExactly("reserve", "charge");
        RunView child = flows.handle(SHIP, "o-1").view().orElseThrow();
        assertThat(child.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(child.parentRunId()).isEqualTo(done.runId());
        assertThat(flows.handle(SHIP, "o-1").query("progress", String.class)).contains("labelled");
        assertThat(flows.journal(done.runId())).extracting(EventView::kind)
            .containsExactly("step", "compensation", "step", "compensation", "signal", "child", "signal");
    }

    @EveryStore
    void a_rejected_order_is_compensated_last_step_first(TaskStore store) throws Exception {
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().signal(ORDER, "o-1", APPROVAL, new Decision("ana", false));

        RunView failed = awaitStatus(run, RunStatus.FAILED);
        assertThat(failed.error()).contains("rejected by ana");
        assertThat(did).containsExactly("reserve", "charge", "refund", "release");
        assertThat(steps(flows, failed)).containsExactly("reserve", "charge", "undo charge", "undo reserve");
    }

    @EveryStore
    void a_cancelled_order_is_compensated_and_a_second_cancel_mid_compensation_changes_nothing(TaskStore store) throws Exception {
        refundHeld = new CountDownLatch(1);
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        awaitStatus(run, RunStatus.WAITING);

        flows.independently().cancel(ORDER, "o-1", "customer asked");
        assertThat(inRefund.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(run.view().orElseThrow().status()).isEqualTo(RunStatus.COMPENSATING);
        flows.independently().cancel(ORDER, "o-1", "customer asked again");
        refundHeld.countDown();

        RunView cancelled = awaitStatus(run, RunStatus.CANCELLED);
        assertThat(cancelled.error()).isEqualTo("The run was cancelled: customer asked");
        assertThat(did).containsExactly("reserve", "charge", "refund", "release");
        assertThat(steps(flows, cancelled)).containsExactly("reserve", "charge", "undo charge", "undo reserve");
    }

    @EveryStore
    void a_compensation_that_fails_leaves_the_run_for_an_operator(TaskStore store) throws Exception {
        refundFails = true;
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "o-1");
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().signal(ORDER, "o-1", APPROVAL, new Decision("ana", false));

        RunView stuck = awaitStatus(run, RunStatus.COMPENSATION_FAILED);
        assertThat(stuck.error()).contains("rejected by ana").contains("undo charge").contains("the gateway refuses refunds");
        assertThat(did).as("the release, registered before the refund, didn't run").containsExactly("reserve", "charge");
    }

    @EveryStore
    void a_child_that_fails_is_thrown_into_its_parent(TaskStore store) throws Exception {
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "bad-1", "bad-1");
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().signal(ORDER, "bad-1", APPROVAL, new Decision("ana", true));

        RunView failed = awaitStatus(run, RunStatus.FAILED);
        assertThat(failed.error()).contains("ChildFailedException").contains("Child run ship/bad-1 ended FAILED")
            .contains("no address for bad-1");
        assertThat(did).containsExactly("reserve", "charge", "refund", "release");
    }

    @EveryStore
    void cancelling_a_parent_cancels_its_unfinished_child(TaskStore store) throws Exception {
        Flows flows = start(store);
        RunHandle<String> run = flows.independently().start(ORDER, "hang-1", "hang-1");
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().signal(ORDER, "hang-1", APPROVAL, new Decision("ana", true));
        RunHandle<String> child = flows.handle(SHIP, "hang-1");
        await("the child to wait", () -> child.view().map(view -> view.status() == RunStatus.WAITING).orElse(false));

        flows.independently().cancel(ORDER, "hang-1", "too slow");

        awaitStatus(run, RunStatus.CANCELLED);
        RunView cancelled = awaitStatus(child, RunStatus.CANCELLED);
        assertThat(cancelled.error()).isEqualTo("The run was cancelled: its parent run order/hang-1 ended CANCELLED");
    }
}
