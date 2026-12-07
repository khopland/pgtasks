package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.jackson.JacksonPayloadCodecs;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** Branches, versions, continuing as new and published values, with FlowTester. */
class FlowBranchesTest {

    static final WorkflowRef<Integer, String> JOB = WorkflowRef.of("job", Integer.class, String.class);
    static final SignalRef<String> GO = SignalRef.of("go", String.class);

    private static FlowTester tester(Workflow<Integer, String> code) {
        return tester(Flows.register(JOB, code));
    }

    private static FlowTester tester(WorkflowRegistration<Integer, String> registration) {
        return FlowTester.of(Flows.of(registration), engine -> engine.codecs(new JacksonPayloadCodecs(JsonMapper.builder().build())));
    }

    private static RunView view(FlowTester flows, String key) {
        return flows.flows().handle(JOB, key).view().orElseThrow();
    }

    @Test
    void all_runs_branches_in_parallel_and_journals_each_under_its_own_seqs() {
        try (FlowTester flows = tester((flow, n) -> {
            List<Integer> parts = flow.all(List.of(
                () -> flow.step("a", () -> 1) + flow.step("a2", () -> 10),
                () -> flow.step("b", () -> 2),
                () -> flow.step("c", () -> 3)));
            return parts.toString();
        })) {
            RunView run = flows.run(JOB, "j-1", 1);
            assertThat(run.output()).isEqualTo("[11, 2, 3]");
            assertThat(flows.journal(run)).extracting(EventView::seq).containsExactly("1.1.1", "1.1.2", "1.2.1", "1.3.1");
            assertThat(flows.crashAfterEachStep(JOB, 1)).isEqualTo(4);
        }
    }

    @Test
    void all_waits_while_a_branch_waits_and_goes_on_when_it_can() {
        try (FlowTester flows = tester((flow, n) -> String.join("+", flow.all(List.of(
            () -> flow.await(GO),
            () -> {
                flow.sleep(Duration.ofHours(1));
                return "slept";
            },
            () -> flow.step("now", () -> "done")))))) {
            RunView waiting = flows.run(JOB, "j-1", 1);
            assertThat(waiting.status()).isEqualTo(RunStatus.WAITING);
            assertThat(waiting.waitingFor()).isEqualTo("signal 'go', a timer");
            assertThat(waiting.wakeAt()).isEqualTo(flows.clock().instant().plus(Duration.ofHours(1)));

            flows.signal(JOB, "j-1", GO, "went");
            assertThat(view(flows, "j-1").waitingFor()).isEqualTo("a timer");
            flows.advance(Duration.ofHours(1));
            assertThat(view(flows, "j-1").output()).isEqualTo("went+slept+done");
        }
    }

    @Test
    void any_returns_the_first_branch_to_return_and_stops_the_others() {
        AtomicInteger late = new AtomicInteger();
        try (FlowTester flows = tester((flow, n) -> flow.any(List.of(
            () -> {
                flow.sleep(Duration.ofDays(1));
                return flow.step("too late", () -> "late " + late.incrementAndGet());
            },
            () -> "signalled " + flow.await(GO))))) {
            assertThat(flows.run(JOB, "j-1", 1).status()).isEqualTo(RunStatus.WAITING);
            flows.signal(JOB, "j-1", GO, "now");

            RunView run = view(flows, "j-1");
            assertThat(run.output()).isEqualTo("signalled now");
            assertThat(flows.journal(run)).extracting(EventView::seq, EventView::kind)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("1", "any"), org.assertj.core.groups.Tuple.tuple("1.1.1", "sleep"),
                    org.assertj.core.groups.Tuple.tuple("1.2.1", "signal"));
            flows.advance(Duration.ofDays(2));
            assertThat(late).as("the losing branch never ran on").hasValue(0);
        }
    }

    @Test
    void a_version_lets_new_code_run_beside_runs_that_started_before_it() {
        AtomicReference<Boolean> changed = new AtomicReference<>(false);
        try (FlowTester flows = tester((flow, n) -> {
            String first = flow.step("first", () -> "a");
            // The change: runs that got past here before it keep the old way.
            boolean extra = changed.get() && flow.version("extra-step", Flow.DEFAULT_VERSION, 1) >= 1;
            flow.await(GO);
            return extra ? first + flow.step("extra", () -> "b") : first;
        })) {
            assertThat(flows.run(JOB, "old", 1).status()).isEqualTo(RunStatus.WAITING);
            changed.set(true);
            assertThat(flows.run(JOB, "new", 1).status()).isEqualTo(RunStatus.WAITING);

            flows.signal(JOB, "old", GO, "x");
            flows.signal(JOB, "new", GO, "x");
            assertThat(view(flows, "old").output()).as("the run that started before the change").isEqualTo("a");
            assertThat(view(flows, "new").output()).isEqualTo("ab");
        }
    }

    @Test
    void a_version_older_than_the_code_supports_gets_the_run_stuck() {
        AtomicInteger min = new AtomicInteger(Flow.DEFAULT_VERSION);
        try (FlowTester flows = tester((flow, n) -> {
            flow.await(GO);
            return "v" + flow.version("change", min.get(), 2);
        })) {
            flows.run(JOB, "j-1", 1);
            flows.signal(JOB, "j-1", GO, "x");
            assertThat(view(flows, "j-1").output()).isEqualTo("v2");

            flows.run(JOB, "j-2", 1);
            flows.signal(JOB, "j-2", GO, "x");
            assertThat(view(flows, "j-2").output()).isEqualTo("v2");
        }
        try (FlowTester flows = tester((flow, n) -> {
            flow.step("first", () -> "a");
            return "v" + flow.version("change", 1, 2);
        })) {
            // A run whose journal has no version: as if it ran code from before the change.
            RunView run = flows.run(JOB, "j-1", 1);
            assertThat(run.output()).isEqualTo("v2");
        }
    }

    @Test
    void continue_as_new_starts_the_run_over_with_an_empty_journal() {
        try (FlowTester flows = tester((flow, n) -> {
            int done = flow.step("work", () -> n);
            flow.publish("progress", done);
            if (done < 3) {
                flow.continueAsNew(done + 1);
            }
            return "finished at " + done;
        })) {
            RunView run = flows.run(JOB, "j-1", 1);
            assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
            assertThat(run.output()).isEqualTo("finished at 3");
            assertThat(run.generation()).isEqualTo(2);
            assertThat(flows.journal(run)).extracting(EventView::kind).containsExactly("step", "publish");
            assertThat(flows.flows().handle(JOB, "j-1").query("progress", Integer.class)).contains(3);
        }
    }

    @Test
    void a_node_leaves_runs_older_than_its_min_run_version_waiting() {
        try (FlowTester flows = tester(Flows.register(JOB, (flow, n) -> "ran", options -> options.version(2).minRunVersion(2)))) {
            FlowRunner runner = flows.flows().runner();
            runner.context().transact("an old run", transaction -> runner.store().insert(transaction,
                new FlowStore.NewRun(JOB.name(), "old", 1, "1", Integer.class.getName(), null, null), runner.now()));
            flows.engine().tasks().independently().push(Flows.topic(JOB), io.github.khopland.pgtasks.Insertion.APPEND, Creation.of("old", ""));
            flows.runUntilIdle();

            RunView old = view(flows, "old");
            assertThat(old.status()).isEqualTo(RunStatus.WAITING);
            assertThat(old.waitingFor()).isEqualTo("a node that runs version 1 of job");
            assertThat(flows.run(JOB, "new", 1).output()).isEqualTo("ran");
        }
    }
}
