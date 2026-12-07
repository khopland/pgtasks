package io.github.khopland.pgtasks.micrometer;

import java.time.Duration;

import io.github.khopland.pgtasks.flow.FlowTester;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.RunStatus;
import io.github.khopland.pgtasks.flow.SignalRef;
import io.github.khopland.pgtasks.flow.StepOptions;
import io.github.khopland.pgtasks.flow.WorkflowRef;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Workflow metrics: runs, steps, replays, and the runs that wait or need an operator. */
class FlowMetricsTest {

    static final WorkflowRef<String, String> ORDER = WorkflowRef.of("order", String.class, String.class);
    static final SignalRef<String> GO = SignalRef.of("go", String.class);

    @Test
    void counts_runs_and_steps_and_how_many_runs_wait() {
        Flows flows = Flows.of(Flows.register(ORDER, (flow, input) -> {
            flow.step("charge", StepOptions.once(), () -> {
                if (input.equals("bad")) {
                    throw new IllegalStateException("declined");
                }
                return "ok";
            });
            return flow.await(GO);
        }));
        MeterRegistry registry = new SimpleMeterRegistry();
        try (FlowTester tester = FlowTester.of(flows)) {
            new FlowMetrics(flows, Duration.ZERO, tester.clock()).bindTo(registry);

            assertThat(tester.run(ORDER, "o-1", "good").status()).isEqualTo(RunStatus.WAITING);
            assertThat(tester.run(ORDER, "o-2", "bad").status()).isEqualTo(RunStatus.FAILED);
            assertThat(registry.get(FlowMetrics.WAITING).tag("workflow", "order").gauge().value()).isEqualTo(1);
            assertThat(registry.get(FlowMetrics.NEEDS_OPERATOR).tag("workflow", "order").gauge().value()).isZero();

            tester.advance(Duration.ofMinutes(5));
            tester.signal(ORDER, "o-1", GO, "now");

            assertThat(registry.get(FlowMetrics.WAITING).gauge().value()).isZero();
            assertThat(registry.get(FlowMetrics.RUNS).tags("workflow", "order", "status", "completed").counter().count()).isEqualTo(1);
            assertThat(registry.get(FlowMetrics.RUNS).tags("workflow", "order", "status", "failed").counter().count()).isEqualTo(1);
            assertThat(registry.get(FlowMetrics.RUN_DURATION).tags("status", "completed").timer().totalTime(java.util.concurrent.TimeUnit.MINUTES))
                .isGreaterThanOrEqualTo(5);
            assertThat(registry.get(FlowMetrics.STEP_DURATION).tags("step", "charge", "outcome", "success").timer().count()).isEqualTo(1);
            assertThat(registry.get(FlowMetrics.STEP_FAILURES).tags("step", "charge").counter().count()).isEqualTo(1);
            assertThat(registry.get(FlowMetrics.REPLAY_EVENTS).summary().count()).as("three activations").isEqualTo(3);
            assertThat(registry.get(FlowMetrics.REPLAY_EVENTS).summary().max()).as("the wake replayed charge and the await").isEqualTo(2);
        }
    }
}
