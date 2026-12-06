package io.github.khopland.pgtasks.flow;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.junit.EveryStore;
import io.github.khopland.pgtasks.spi.TaskStore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What every flow store must do, run against each store: the TCK of {@link FlowStore}. */
class FlowStoreTest {

    private static final Instant T = Instant.parse("2026-12-06T10:00:00Z");

    /** Runs the checks with the flow store of an engine on the store, its schema applied. */
    private static void with(TaskStore store, Check check) throws Exception {
        ExtensionContext[] context = new ExtensionContext[1];
        try (TaskEngine engine = TaskEngine.builder().store(store).extension(Flows.of()).extension(
            io.github.khopland.pgtasks.engine.extension.Extension.of("probe", installed -> context[0] = installed)).build().start()) {
            check.run(context[0], context[0].capability(FlowStore.class));
        }
    }

    @FunctionalInterface
    private interface Check {
        void run(ExtensionContext context, FlowStore flows) throws Exception;
    }

    private static boolean bool(ExtensionContext context, ExtensionContext.Work<Boolean> work) {
        return context.transact("checking", work);
    }

    private static Optional<RunView> run(ExtensionContext context, ExtensionContext.Work<Optional<RunView>> work) {
        return context.transact("reading a run", work);
    }

    private static List<RunView> runs(ExtensionContext context, ExtensionContext.Work<List<RunView>> work) {
        return context.transact("listing runs", work);
    }

    private static List<EventView> events(ExtensionContext context, ExtensionContext.Work<List<EventView>> work) {
        return context.transact("reading a journal", work);
    }

    private static EventView event(String seq, int ordinal) {
        return new EventView(seq, ordinal, "step", "s" + seq, "r" + seq, String.class.getName(), null, null, 1, T, T);
    }

    @EveryStore
    void a_run_is_added_once_per_workflow_and_key(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            FlowStore.NewRun run = new FlowStore.NewRun("wf", "k", 3, "in", "java.lang.String");
            assertThat(bool(context, tx -> flows.insert(tx, run, T))).isTrue();
            assertThat(bool(context, tx -> flows.insert(tx, run, T))).isFalse();
            assertThat(bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k2", 1, null, null), T))).isTrue();

            RunView found = run(context, tx -> flows.find(tx, "wf", "k")).orElseThrow();
            assertThat(found).extracting(RunView::status, RunView::version, RunView::activation, RunView::input, RunView::journalLength)
                .containsExactly(RunStatus.PENDING, 3, 0L, "in", 0);
            assertThat(run(context, tx -> flows.find(tx, found.runId()))).contains(found);
            assertThat(runs(context, tx -> flows.runs(tx, new RunQuery("wf", null, null), 10)))
                .extracting(RunView::runKey).containsExactly("k2", "k");
            assertThat(runs(context, tx -> flows.runs(tx, new RunQuery("wf", RunStatus.PENDING, found.runId() + 1), 1)))
                .extracting(RunView::runKey).containsExactly("k");
        });
    }

    @EveryStore
    void a_rolled_back_transaction_leaves_nothing(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            assertThatThrownBy(() -> context.transact("insert and fail", tx -> {
                flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null), T);
                long id = flows.find(tx, "wf", "k").orElseThrow().runId();
                flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T);
                flows.append(tx, id, 1, event("1", 0), T);
                throw new IllegalStateException("roll back");
            })).hasMessage("roll back");
            assertThat(run(context, tx -> flows.find(tx, "wf", "k"))).isEmpty();

            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null), T));
            long id = run(context, tx -> flows.find(tx, "wf", "k")).orElseThrow().runId();
            run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T));
            assertThatThrownBy(() -> context.transact("append and fail", tx -> {
                flows.append(tx, id, 1, event("1", 0), T);
                flows.settle(tx, id, 1, RunStatus.COMPLETED, "out", null, T);
                throw new IllegalStateException("roll back");
            })).hasMessage("roll back");
            assertThat(events(context, tx -> flows.journal(tx, id))).isEmpty();
            assertThat(run(context, tx -> flows.find(tx, id)).orElseThrow())
                .extracting(RunView::status, RunView::journalLength).containsExactly(RunStatus.RUNNING, 0);
        });
    }

    @EveryStore
    void each_activation_fences_out_the_ones_before_it(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null), T));
            RunView first = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(first).extracting(RunView::activation, RunView::status).containsExactly(1L, RunStatus.RUNNING);
            assertThat(bool(context, tx -> flows.append(tx, first.runId(), 1, event("1", 0), T))).isTrue();

            RunView second = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(second.activation()).isEqualTo(2);
            assertThat(bool(context, tx -> flows.fence(tx, first.runId(), 1))).isFalse();
            assertThat(bool(context, tx -> flows.append(tx, first.runId(), 1, event("2", 1), T))).isFalse();
            assertThat(bool(context, tx -> flows.settle(tx, first.runId(), 1, RunStatus.COMPLETED, "x", null, T))).isFalse();
            assertThat(bool(context, tx -> flows.fence(tx, first.runId(), 2))).isTrue();
            assertThat(bool(context, tx -> flows.append(tx, first.runId(), 2, event("2", 1), T))).isTrue();
            assertThat(bool(context, tx -> flows.settle(tx, first.runId(), 2, RunStatus.COMPLETED, "out", null, T))).isTrue();

            RunView finished = run(context, tx -> flows.find(tx, first.runId())).orElseThrow();
            assertThat(finished).extracting(RunView::status, RunView::output, RunView::journalLength).containsExactly(RunStatus.COMPLETED, "out", 2);
            assertThat(finished.finishedAt()).isEqualTo(T);
            assertThat(events(context, tx -> flows.journal(tx, first.runId()))).containsExactly(event("1", 0), event("2", 1));
            Optional<RunView> none = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T));
            assertThat(none).as("a finished run isn't activated").isEmpty();
            assertThat(run(context, tx -> flows.activate(tx, "wf", "nope", Set.of(RunStatus.PENDING), T))).isEmpty();
        });
    }

    @EveryStore
    void a_failed_step_is_journaled_with_its_error(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null), T));
            RunView run = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            EventView failed = new EventView("1", 0, "step", "charge", null, null, "java.lang.IllegalStateException", "declined", 3, T, T);
            bool(context, tx -> flows.append(tx, run.runId(), 1, failed, T));
            assertThat(events(context, tx -> flows.journal(tx, run.runId()))).containsExactly(failed);
            assertThat(List.of(failed.failed())).containsExactly(true);
        });
    }
}
