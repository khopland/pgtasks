package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** FlowTester, as an application's test uses it. */
class FlowTesterTest {

    record Request(String customer, int amount) {
    }

    static final WorkflowRef<Request, String> CHECKOUT = WorkflowRef.of("checkout", Request.class, String.class);

    private static FlowTester tester(Workflow<Request, String> code) {
        return FlowTester.of(Flows.of(Flows.register(CHECKOUT, code)), engine -> engine.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())));
    }

    @Test
    void runs_a_workflow_and_shows_its_steps() {
        try (FlowTester flows = tester((flow, request) -> {
            int price = flow.step("price", () -> request.amount() * 10);
            String receipt = flow.call("charge", key -> request.customer() + " paid " + price + " (" + key + ")");
            return flow.step("receipt", () -> receipt);
        })) {
            RunView run = flows.run(CHECKOUT, "c-1", new Request("ada", 3));

            assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(run.output()).isEqualTo("ada paid 30 (checkout/c-1/2)");
            assertThat(flows.steps(run)).containsExactly("price", "charge", "receipt");
        }
    }

    @Test
    void a_replay_safe_workflow_survives_a_crash_after_each_step() {
        try (FlowTester flows = tester((flow, request) -> {
            String id = flow.uuid().toString();
            int price = flow.step("price", () -> request.amount() * 10);
            flow.step("audit", () -> null);
            return flow.step("receipt", () -> request.customer() + " " + price + " " + id.length());
        })) {
            assertThat(flows.crashAfterEachStep(CHECKOUT, new Request("ada", 3))).isEqualTo(4);
        }
    }

    @Test
    void a_workflow_that_isnt_replay_safe_is_caught() {
        AtomicInteger activations = new AtomicInteger();
        try (FlowTester flows = tester((flow, request) -> {
            // Reads state outside the run: a different branch on replay.
            if (activations.incrementAndGet() % 2 == 1) {
                flow.step("fast path", () -> "fast");
            } else {
                flow.step("slow path", () -> "slow");
            }
            return flow.step("done", () -> "done");
        })) {
            assertThatThrownBy(() -> flows.crashAfterEachStep(CHECKOUT, new Request("ada", 3)))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("is STUCK, not COMPLETED")
                .hasMessageContaining("Journal seq 1 is step 'slow path', but the code now calls step 'fast path'");
        }
    }

    record Approval(String by) {
    }

    static final SignalRef<Approval> APPROVAL = SignalRef.of("approval", Approval.class);

    /** Charges, then waits up to 3 days for an approval. */
    private static Workflow<Request, String> approvalFlow() {
        return (flow, request) -> {
            flow.step("reserve", () -> request.customer());
            Optional<Approval> approval = flow.await(APPROVAL, Duration.ofDays(3));
            return approval.map(by -> "approved by " + by.by()).orElse("expired");
        };
    }

    @Test
    void a_run_waiting_three_days_for_approval_takes_no_time() {
        try (FlowTester flows = tester(approvalFlow())) {
            long started = System.nanoTime();
            RunView waiting = flows.run(CHECKOUT, "c-1", new Request("ada", 3));
            assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
            assertThat(waiting.waitingFor()).isEqualTo("signal 'approval'");
            assertThat(waiting.wakeAt()).isEqualTo(flows.clock().instant().plus(Duration.ofDays(3)));

            flows.advance(Duration.ofDays(2));
            assertThat(flows.flows().handle(CHECKOUT, "c-1").status()).isEqualTo(RunStatus.WAITING);
            flows.advance(Duration.ofDays(1));
            RunView expired = flows.flows().handle(CHECKOUT, "c-1").view().orElseThrow();
            Duration took = Duration.ofNanos(System.nanoTime() - started);

            assertThat(expired.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(expired.output()).isEqualTo("expired");
            assertThat(took).as("three days in the run's time").isLessThan(Duration.ofSeconds(2));
        }
    }

    @Test
    void a_signal_completes_a_waiting_run() {
        try (FlowTester flows = tester(approvalFlow())) {
            RunHandle<String> run = flows.start(CHECKOUT, "c-1", new Request("ada", 3));
            flows.runUntilIdle();
            flows.advance(Duration.ofHours(5));
            flows.signal(CHECKOUT, "c-1", APPROVAL, new Approval("ana"));

            RunView done = flows.view(run);
            assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(done.output()).isEqualTo("approved by ana");
            assertThat(flows.pendingSignals(done)).isZero();
            assertThat(flows.journal(done)).extracting(EventView::kind).containsExactly("step", "signal");
        }
    }

    @Test
    void a_step_whose_next_attempt_is_minutes_off_waits_without_a_thread() {
        AtomicInteger attempts = new AtomicInteger();
        StepOptions slowRetries = StepOptions.DEFAULT.attempts(3).backoff(Duration.ofMinutes(1), Duration.ofMinutes(10));
        try (FlowTester flows = tester((flow, request) -> flow.call("charge", slowRetries, key -> {
            if (attempts.incrementAndGet() < 3) {
                throw new IllegalStateException("gateway down");
            }
            return "charged on attempt " + attempts.get();
        }))) {
            RunView first = flows.run(CHECKOUT, "c-1", new Request("ada", 3));
            assertThat(first.status()).isEqualTo(RunStatus.WAITING);
            assertThat(first.waitingFor()).isEqualTo("attempt 2 of step 'charge'");
            assertThat(flows.journal(first)).extracting(EventView::kind, EventView::attempts, EventView::error)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("step_retry", 1, "gateway down"));

            flows.advance(Duration.ofMinutes(1));
            RunView second = flows.flows().handle(CHECKOUT, "c-1").view().orElseThrow();
            assertThat(second.waitingFor()).isEqualTo("attempt 3 of step 'charge'");
            flows.advance(Duration.ofMinutes(2));

            RunView done = flows.flows().handle(CHECKOUT, "c-1").view().orElseThrow();
            assertThat(done.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(done.output()).isEqualTo("charged on attempt 3");
            assertThat(flows.journal(done)).extracting(EventView::kind, EventView::attempts)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("step", 3));
        }
    }

    @Test
    void a_workflow_that_sleeps_survives_a_crash_after_each_step() {
        try (FlowTester flows = tester((flow, request) -> {
            int price = flow.step("price", () -> request.amount() * 10);
            flow.sleep(Duration.ofHours(1));
            return flow.step("receipt", () -> request.customer() + " " + price);
        })) {
            assertThat(flows.crashAfterEachStep(CHECKOUT, new Request("ada", 3))).isEqualTo(3);
        }
    }

    @Test
    void a_stuck_run_is_cancelled_without_running_its_code() {
        AtomicInteger activations = new AtomicInteger();
        try (FlowTester flows = tester((flow, request) -> {
            if (activations.incrementAndGet() == 1) {
                flow.step("old", () -> "x");
                flow.sleep(Duration.ofMinutes(1));
            }
            return flow.step("new", () -> "y");
        })) {
            flows.run(CHECKOUT, "c-1", new Request("ada", 3));
            flows.runToEnd();
            assertThat(flows.flows().handle(CHECKOUT, "c-1").status()).isEqualTo(RunStatus.STUCK);

            flows.cancel(CHECKOUT, "c-1", "abandoned");
            RunView cancelled = flows.flows().handle(CHECKOUT, "c-1").view().orElseThrow();
            assertThat(cancelled.status()).isEqualTo(RunStatus.CANCELLED);
            assertThat(cancelled.error()).isEqualTo("The run was cancelled: abandoned");
        }
    }

    @Test
    void a_journal_from_production_is_replayed_against_new_code_before_it_ships() {
        RunView run;
        java.util.List<EventView> journal;
        AtomicInteger charged = new AtomicInteger();
        // As deployed: the run waits for approval after charging.
        try (FlowTester before = tester((flow, request) -> {
            flow.step("charge", charged::incrementAndGet);
            return flow.await(SignalRef.of("approval", String.class)) + " " + request.customer();
        })) {
            run = before.run(CHECKOUT, "c-1", new Request("ada", 3));
            journal = before.journal(run);
        }
        assertThat(run.status()).isEqualTo(RunStatus.WAITING);

        // A change that adds a step after the wait still matches the run in flight.
        try (FlowTester compatible = tester((flow, request) -> {
            flow.step("charge", charged::incrementAndGet);
            String approval = flow.await(SignalRef.of("approval", String.class));
            return flow.step("email", () -> approval + " " + request.customer());
        })) {
            assertThat(compatible.replay(CHECKOUT, run, journal)).isEqualTo(2);
        }
        // One that adds a step before it doesn't.
        try (FlowTester breaking = tester((flow, request) -> {
            flow.step("fraud check", () -> true);
            flow.step("charge", charged::incrementAndGet);
            return flow.await(SignalRef.of("approval", String.class));
        })) {
            assertThatThrownBy(() -> breaking.replay(CHECKOUT, run, journal)).isInstanceOf(AssertionError.class)
                .hasCauseInstanceOf(NonDeterminismException.class).hasMessageContaining("fraud check");
        }
        assertThat(charged).as("replays run no step").hasValue(1);
    }
}
