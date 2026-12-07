package io.github.khopland.pgtasks.flow;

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
}
