package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.ManualClock;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.junit.jupiter.api.AfterEach;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs that sleep, await signals, time out, are cancelled and pass their deadlines, in memory and
 * on Postgres. Postgres keeps time by its own clock, so the waits here are short and real.
 */
class FlowWaitingTest {

    record Approval(String by) {
    }

    static final SignalRef<Approval> APPROVAL = SignalRef.of("approval", Approval.class);
    static final WorkflowRef<String, String> ORDER = WorkflowRef.of("order", String.class, String.class);

    private final List<TaskEngine> engines = new ArrayList<>();
    private boolean manualClock;

    @AfterEach
    void stop() {
        engines.forEach(TaskEngine::close);
    }

    private Flows start(TaskStore store, Workflow<String, String> code) {
        return start(store, Flows.register(ORDER, code));
    }

    private Flows start(TaskStore store, WorkflowRegistration<String, String> registration) {
        Flows flows = Flows.of(registration);
        manualClock = store.clock() instanceof ManualClock;
        engines.add(TaskEngine.builder().store(store).node("node-" + engines.size())
            .codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())).extension(flows).build().start());
        return flows;
    }

    /** Waits for a condition, moving a manual clock on as real time passes, so timers come due. */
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

    private void awaitStatus(RunHandle<?> run, RunStatus status) throws InterruptedException {
        await(run + " to be " + status, () -> run.view().map(view -> view.status() == status).orElse(false));
    }

    private static List<String> kinds(Flows flows, RunHandle<?> run) {
        return flows.journal(run.view().orElseThrow().runId()).stream().map(event -> event.kind() + (event.name() == null ? "" : " " + event.name()))
            .toList();
    }

    /** No driver task of the workflow is left waiting to run, nor stuck: a run that's over leaves nothing behind. */
    private void assertNoDriverLeft(Flows flows) throws InterruptedException {
        TaskEngine engine = engines.getFirst();
        EnumSet<QueueState> open = EnumSet.of(QueueState.READY, QueueState.SCHEDULED, QueueState.RETRYING, QueueState.ACTIVE,
            QueueState.SUSPENDED, QueueState.DEAD_LETTER);
        await("the driver tasks to be done", () -> engine.admin().tasks(Flows.topic(ORDER).name(), TaskQuery.ALL, 50).stream()
            .noneMatch(task -> task.queueState() != null && open.contains(task.queueState())));
    }

    @EveryStore
    void a_run_sleeps_and_goes_on_after(TaskStore store) throws Exception {
        Flows flows = start(store, (flow, input) -> {
            String before = flow.step("before", () -> "a");
            flow.sleep(Duration.ofMillis(800));
            return before + flow.step("after", () -> "b");
        });

        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "x");

        awaitStatus(run, RunStatus.COMPLETED);
        assertThat(run.await(Duration.ofSeconds(1))).isEqualTo("ab");
        assertThat(kinds(flows, run)).containsExactly("step before", "sleep", "step after");
        List<EventView> journal = flows.journal(run.view().orElseThrow().runId());
        assertThat(journal.get(2).finishedAt()).as("the step after the sleep ran once it was due")
            .isAfterOrEqualTo(java.time.Instant.parse(journal.get(1).result()));
        assertThat(run.view().orElseThrow().activation()).isEqualTo(2);
        assertNoDriverLeft(flows);
    }

    @EveryStore
    void a_signal_wakes_a_run_that_awaits_it(TaskStore store) throws Exception {
        AtomicInteger before = new AtomicInteger();
        Flows flows = start(store, (flow, input) -> {
            flow.step("ask", before::incrementAndGet);
            Approval approval = flow.await(APPROVAL);
            return input + " approved by " + approval.by();
        });

        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "order 1");
        awaitStatus(run, RunStatus.WAITING);
        RunView waiting = run.view().orElseThrow();
        assertThat(waiting.waitingFor()).isEqualTo("signal 'approval'");
        assertThat(waiting.wakeAt()).isNull();
        assertThat(kinds(flows, run)).containsExactly("step ask", "await approval");

        flows.independently().signal(ORDER, "o-1", APPROVAL, new Approval("ana"));

        awaitStatus(run, RunStatus.COMPLETED);
        assertThat(run.await(Duration.ofSeconds(1))).isEqualTo("order 1 approved by ana");
        assertThat(kinds(flows, run)).as("the signal took the await's place").containsExactly("step ask", "signal approval");
        assertThat(before).hasValue(1);
        assertThat(run.view().orElseThrow()).extracting(RunView::waitingFor, RunView::wakeAt).containsExactly(null, null);
        assertNoDriverLeft(flows);
    }

    @EveryStore
    void signals_sent_early_are_kept_once_per_dedup_key_and_an_await_times_out(TaskStore store) throws Exception {
        Flows flows = start(store, (flow, input) -> {
            Approval first = flow.await(APPROVAL);
            Optional<Approval> second = flow.await(APPROVAL, Duration.ofMillis(800));
            return first.by() + "/" + second.map(Approval::by).orElse("none");
        });
        TaskEngine engine = engines.getFirst();

        // Started and signalled twice by a webhook delivered twice, before the run's first activation.
        engine.admin().pause(Flows.topic(ORDER).name());
        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "x");
        flows.independently().signal(ORDER, "o-1", APPROVAL, new Approval("ana"), "hook-7");
        flows.independently().signal(ORDER, "o-1", APPROVAL, new Approval("ana again"), "hook-7");
        assertThat(run.view().orElseThrow().activation()).isZero();
        engine.admin().resume(Flows.topic(ORDER).name());

        awaitStatus(run, RunStatus.COMPLETED);
        assertThat(run.await(Duration.ofSeconds(1))).isEqualTo("ana/none");
        assertThat(kinds(flows, run)).containsExactly("signal approval", "timeout approval");
        assertNoDriverLeft(flows);
    }

    @EveryStore
    void a_signal_during_an_activation_is_seen_by_it_or_the_next(TaskStore store) throws Exception {
        CountDownLatch inStep = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Flows flows = start(store, (flow, input) -> {
            flow.step("slow", () -> {
                inStep.countDown();
                return release.await(10, TimeUnit.SECONDS);
            });
            return flow.await(APPROVAL).by();
        });

        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "x");
        assertThat(inStep.await(10, TimeUnit.SECONDS)).isTrue();
        flows.independently().signal(ORDER, "o-1", APPROVAL, new Approval("ana"));
        release.countDown();

        awaitStatus(run, RunStatus.COMPLETED);
        assertThat(run.await(Duration.ofSeconds(1))).isEqualTo("ana");
        assertNoDriverLeft(flows);
    }

    @EveryStore
    void cancelling_a_waiting_run_ends_it_cancelled(TaskStore store) throws Exception {
        Flows flows = start(store, (flow, input) -> flow.await(APPROVAL).by());

        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "x");
        awaitStatus(run, RunStatus.WAITING);
        flows.independently().cancel(ORDER, "o-1", "the customer changed their mind");

        awaitStatus(run, RunStatus.CANCELLED);
        assertThat(run.view().orElseThrow().error()).isEqualTo("The run was cancelled: the customer changed their mind");
        assertThatThrownBy(() -> run.await(Duration.ofSeconds(5))).isInstanceOf(RunFailedException.class);
        assertNoDriverLeft(flows);
    }

    @EveryStore
    void a_cancelled_run_stops_at_its_next_call_even_if_the_workflow_catches_it(TaskStore store) throws Exception {
        CountDownLatch inStep = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger after = new AtomicInteger();
        Flows flows = start(store, (flow, input) -> {
            flow.step("slow", () -> {
                inStep.countDown();
                return release.await(10, TimeUnit.SECONDS);
            });
            try {
                flow.step("next", after::incrementAndGet);
            } catch (CancelledException e) {
                flow.step("cleanup", after::incrementAndGet);
            }
            return "done";
        });

        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "x");
        assertThat(inStep.await(10, TimeUnit.SECONDS)).isTrue();
        flows.independently().cancel(ORDER, "o-1", "stop");
        release.countDown();

        awaitStatus(run, RunStatus.CANCELLED);
        assertThat(after).as("no step ran after the cancel").hasValue(0);
        assertThat(kinds(flows, run)).as("the step running when it came finished").containsExactly("step slow");
        assertNoDriverLeft(flows);
    }

    @EveryStore
    void a_run_past_its_deadline_is_cancelled(TaskStore store) throws Exception {
        Flows flows = start(store, Flows.register(ORDER, (flow, input) -> flow.await(APPROVAL).by(), options -> options.deadline(Duration.ofMillis(800))));

        RunHandle<String> run = flows.independently().start(ORDER, "o-1", "x");
        awaitStatus(run, RunStatus.WAITING);
        RunView waiting = run.view().orElseThrow();
        assertThat(waiting.wakeAt()).as("a run waiting for a signal wakes at its deadline").isEqualTo(waiting.deadline());

        awaitStatus(run, RunStatus.CANCELLED);
        assertThat(run.view().orElseThrow().error()).startsWith("The run was cancelled: its deadline passed at ");
        assertNoDriverLeft(flows);
    }
}
