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

    private static Optional<FlowStore.Signal> taken(ExtensionContext context, ExtensionContext.Work<Optional<FlowStore.Signal>> work) {
        return context.transact("taking a signal", work);
    }

    private static FlowStore.Appended appended(ExtensionContext context, ExtensionContext.Work<FlowStore.Appended> work) {
        return context.transact("journaling", work);
    }

    private static Optional<FlowStore.Value> value(ExtensionContext context, ExtensionContext.Work<Optional<FlowStore.Value>> work) {
        return context.transact("reading a value", work);
    }

    private static int count(ExtensionContext context, ExtensionContext.Work<Integer> work) {
        return context.transact("counting", work);
    }

    private static EventView event(String seq, int ordinal) {
        return new EventView(seq, ordinal, "step", "s" + seq, "r" + seq, String.class.getName(), null, null, 1, T, T);
    }

    @EveryStore
    void a_run_is_added_once_per_workflow_and_key(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            FlowStore.NewRun run = new FlowStore.NewRun("wf", "k", 3, "in", "java.lang.String", null, null);
            assertThat(bool(context, tx -> flows.insert(tx, run, T))).isTrue();
            assertThat(bool(context, tx -> flows.insert(tx, run, T))).isFalse();
            assertThat(bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k2", 1, null, null, null, null), T))).isTrue();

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
                flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, null, null), T);
                long id = flows.find(tx, "wf", "k").orElseThrow().runId();
                flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T);
                flows.append(tx, id, 1, event("1", 0), false, T);
                throw new IllegalStateException("roll back");
            })).hasMessage("roll back");
            assertThat(run(context, tx -> flows.find(tx, "wf", "k"))).isEmpty();

            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, null, null), T));
            long id = run(context, tx -> flows.find(tx, "wf", "k")).orElseThrow().runId();
            run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T));
            assertThatThrownBy(() -> context.transact("append and fail", tx -> {
                flows.append(tx, id, 1, event("1", 0), false, T);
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
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, null, null), T));
            RunView first = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(first).extracting(RunView::activation, RunView::status).containsExactly(1L, RunStatus.RUNNING);
            assertThat(appended(context, tx -> flows.append(tx, first.runId(), 1, event("1", 0), false, T))).isEqualTo(FlowStore.Appended.WRITTEN);

            RunView second = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(second.activation()).isEqualTo(2);
            assertThat(bool(context, tx -> flows.fence(tx, first.runId(), 1))).isFalse();
            assertThat(appended(context, tx -> flows.append(tx, first.runId(), 1, event("2", 1), false, T))).isEqualTo(FlowStore.Appended.FENCED);
            assertThat(bool(context, tx -> flows.settle(tx, first.runId(), 1, RunStatus.COMPLETED, "x", null, T))).isFalse();
            assertThat(bool(context, tx -> flows.fence(tx, first.runId(), 2))).isTrue();
            assertThat(appended(context, tx -> flows.append(tx, first.runId(), 2, event("2", 1), false, T))).isEqualTo(FlowStore.Appended.WRITTEN);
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
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, null, null), T));
            RunView run = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            EventView failed = new EventView("1", 0, "step", "charge", null, null, "java.lang.IllegalStateException", "declined", 3, T, T);
            appended(context, tx -> flows.append(tx, run.runId(), 1, failed, false, T));
            assertThat(events(context, tx -> flows.journal(tx, run.runId()))).containsExactly(failed);
            assertThat(List.of(failed.failed())).containsExactly(true);
        });
    }

    @EveryStore
    void a_wait_is_journaled_in_place_and_the_run_says_what_it_waits_for(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            Instant deadline = T.plusSeconds(3600);
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, deadline, null), T));
            RunView run = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(run.deadline()).isEqualTo(deadline);
            EventView waiting = new EventView("1", 0, "await", "approval", T.plusSeconds(60).toString(), null, null, null, 1, T, T);
            assertThat(appended(context, tx -> flows.append(tx, run.runId(), 1, waiting, false, T))).isEqualTo(FlowStore.Appended.WRITTEN);
            assertThat(bool(context, tx -> flows.waiting(tx, run.runId(), 1, "signal 'approval'", T.plusSeconds(60), T))).isTrue();
            assertThat(run(context, tx -> flows.find(tx, run.runId())).orElseThrow())
                .extracting(RunView::status, RunView::waitingFor, RunView::wakeAt)
                .containsExactly(RunStatus.WAITING, "signal 'approval'", T.plusSeconds(60));

            RunView again = run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(bool(context, tx -> flows.waiting(tx, run.runId(), 1, "stale", null, T))).isFalse();
            EventView received = new EventView("1", 1, "signal", "approval", "yes", String.class.getName(), null, null, 1, T, T);
            assertThat(appended(context, tx -> flows.append(tx, run.runId(), 2, received, true, T))).isEqualTo(FlowStore.Appended.WRITTEN);
            assertThat(events(context, tx -> flows.journal(tx, run.runId()))).containsExactly(received);
            assertThat(bool(context, tx -> flows.settle(tx, run.runId(), again.activation(), RunStatus.COMPLETED, null, null, T))).isTrue();
            assertThat(run(context, tx -> flows.find(tx, run.runId())).orElseThrow())
                .extracting(RunView::journalLength, RunView::waitingFor, RunView::wakeAt).containsExactly(1, null, null);
        });
    }

    @EveryStore
    void signals_are_kept_per_run_once_per_dedup_key_and_taken_oldest_first(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            assertThat(bool(context, tx -> flows.signal(tx, "wf", "k", "approval", "early", "java.lang.String", null, T)))
                .as("no such run").isFalse();
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, null, null), T));
            long id = run(context, tx -> flows.find(tx, "wf", "k")).orElseThrow().runId();
            assertThat(bool(context, tx -> flows.signal(tx, "wf", "k", "approval", "first", "java.lang.String", "hook-1", T))).isTrue();
            assertThat(bool(context, tx -> flows.signal(tx, "wf", "k", "approval", "again", "java.lang.String", "hook-1", T))).isFalse();
            assertThat(bool(context, tx -> flows.signal(tx, "wf", "k", "other", "x", "java.lang.String", null, T))).isTrue();
            assertThat(bool(context, tx -> flows.signal(tx, "wf", "k", "approval", "second", "java.lang.String", null, T))).isTrue();
            assertThat(count(context, tx -> flows.pendingSignals(tx, id))).isEqualTo(3);

            assertThatThrownBy(() -> context.transact("take and fail", tx -> {
                flows.take(tx, id, "approval", "1");
                throw new IllegalStateException("roll back");
            })).hasMessage("roll back");
            assertThat(taken(context, tx -> flows.take(tx, id, "approval", "1")))
                .contains(new FlowStore.Signal("first", "java.lang.String"));
            assertThat(taken(context, tx -> flows.take(tx, id, "approval", "2")))
                .contains(new FlowStore.Signal("second", "java.lang.String"));
            assertThat(taken(context, tx -> flows.take(tx, id, "approval", "3"))).isEmpty();
            assertThat(count(context, tx -> flows.pendingSignals(tx, id))).isEqualTo(1);

            run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T));
            bool(context, tx -> flows.settle(tx, id, 1, RunStatus.COMPLETED, null, null, T));
            assertThat(bool(context, tx -> flows.signal(tx, "wf", "k", "approval", "late", "java.lang.String", null, T)))
                .as("a finished run gets no signals").isFalse();
        });
    }

    @EveryStore
    void a_cancel_keeps_its_first_reason_and_skips_finished_runs(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            assertThat(bool(context, tx -> flows.cancel(tx, "wf", "k", "no run", T))).isFalse();
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "k", 1, null, null, null, null), T));
            assertThat(bool(context, tx -> flows.cancel(tx, "wf", "k", "customer asked", T))).isTrue();
            assertThat(bool(context, tx -> flows.cancel(tx, "wf", "k", "again", T))).isTrue();
            RunView run = run(context, tx -> flows.find(tx, "wf", "k")).orElseThrow();
            assertThat(run.cancelRequested()).isEqualTo("customer asked");
            run(context, tx -> flows.activate(tx, "wf", "k", FlowRunner.ACTIVATABLE, T));
            assertThat(appended(context, tx -> flows.append(tx, run.runId(), 1, event("1", 0), false, T)))
                .as("a checkpoint tells the activation it was asked to stop").isEqualTo(FlowStore.Appended.CANCEL_REQUESTED);
            bool(context, tx -> flows.settle(tx, run.runId(), 1, RunStatus.CANCELLED, null, "cancelled", T));
            assertThat(bool(context, tx -> flows.cancel(tx, "wf", "k", "too late", T))).isFalse();
        });
    }

    @EveryStore
    void children_are_adopted_listed_and_a_restart_clears_the_journal_but_keeps_state(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "parent", 1, null, null, null, null), T));
            long parent = run(context, tx -> flows.find(tx, "wf", "parent")).orElseThrow().runId();
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "child", 1, "in", null, null, parent), T));
            bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", "orphan", 1, null, null, null, null), T));
            long orphan = run(context, tx -> flows.find(tx, "wf", "orphan")).orElseThrow().runId();
            assertThat(bool(context, tx -> flows.adopt(tx, orphan, parent))).isTrue();
            assertThat(bool(context, tx -> flows.adopt(tx, orphan, parent))).as("already ours").isTrue();
            assertThat(bool(context, tx -> flows.adopt(tx, orphan, orphan))).as("another's").isFalse();
            assertThat(runs(context, tx -> flows.children(tx, parent))).extracting(RunView::runKey).containsExactly("child", "orphan");

            RunView child = run(context, tx -> flows.activate(tx, "wf", "child", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            assertThat(child.parentRunId()).isEqualTo(parent);
            appended(context, tx -> flows.append(tx, child.runId(), 1, event("1", 0), false, T));
            context.transact("publish", tx -> {
                flows.publish(tx, child.runId(), "progress", new FlowStore.Value("1", "java.lang.Integer"), T);
                flows.publish(tx, child.runId(), "progress", new FlowStore.Value("2", "java.lang.Integer"), T);
                return null;
            });
            assertThat(bool(context, tx -> flows.restart(tx, child.runId(), 0, "next", T))).as("fenced").isFalse();
            assertThat(bool(context, tx -> flows.restart(tx, child.runId(), 1, "next", T))).isTrue();
            RunView restarted = run(context, tx -> flows.find(tx, child.runId())).orElseThrow();
            assertThat(restarted).extracting(RunView::status, RunView::input, RunView::journalLength, RunView::generation)
                .containsExactly(RunStatus.PENDING, "next", 0, 1);
            assertThat(events(context, tx -> flows.journal(tx, child.runId()))).isEmpty();
            assertThat(value(context, tx -> flows.state(tx, child.runId(), "progress")))
                .contains(new FlowStore.Value("2", "java.lang.Integer"));
            assertThat(value(context, tx -> flows.state(tx, child.runId(), "nothing"))).isEmpty();
        });
    }

    @EveryStore
    void operators_terminate_and_reopen_runs_and_finished_runs_are_counted_and_purged(TaskStore store) throws Exception {
        with(store, (context, flows) -> {
            for (String key : List.of("a", "b", "c")) {
                bool(context, tx -> flows.insert(tx, new FlowStore.NewRun("wf", key, 1, null, null, null, null), T));
            }
            RunView a = run(context, tx -> flows.activate(tx, "wf", "a", FlowRunner.ACTIVATABLE, T)).orElseThrow();
            appended(context, tx -> flows.append(tx, a.runId(), 1, event("1", 0), false, T));
            EventView failed = new EventView("2", 1, "step", "charge", null, null, "java.lang.IllegalStateException", "declined", 3, T, T);
            appended(context, tx -> flows.append(tx, a.runId(), 1, failed, false, T));
            bool(context, tx -> flows.settle(tx, a.runId(), 1, RunStatus.FAILED, null, "declined", T));

            Instant later = T.plusSeconds(60);
            assertThat(run(context, tx -> flows.reopen(tx, a.runId(), Set.of(RunStatus.STUCK), Set.of("2"), null, later)))
                .as("not in that status").isEmpty();
            RunView before = run(context, tx -> flows.reopen(tx, a.runId(), Set.of(RunStatus.FAILED), Set.of("2"), null, later)).orElseThrow();
            assertThat(before.status()).isEqualTo(RunStatus.FAILED);
            RunView reopened = run(context, tx -> flows.find(tx, a.runId())).orElseThrow();
            assertThat(reopened).extracting(RunView::status, RunView::activation, RunView::error, RunView::finishedAt, RunView::journalLength)
                .containsExactly(RunStatus.PENDING, 2L, null, null, 1);
            assertThat(bool(context, tx -> flows.fence(tx, a.runId(), 1))).as("the activation before is fenced out").isFalse();
            assertThat(events(context, tx -> flows.journal(tx, a.runId()))).containsExactly(event("1", 0));

            EventView skipped = new EventView("1", 0, "step", "s1", null, null, null, null, 1, T, later);
            run(context, tx -> flows.reopen(tx, a.runId(), Set.of(RunStatus.PENDING), Set.of(), skipped, later));
            assertThat(events(context, tx -> flows.journal(tx, a.runId()))).as("replaced in place").containsExactly(skipped);

            RunView b = run(context, tx -> flows.find(tx, "wf", "b")).orElseThrow();
            assertThat(run(context, tx -> flows.terminate(tx, b.runId(), "by hand", later))).isPresent();
            assertThat(run(context, tx -> flows.terminate(tx, b.runId(), "again", later))).as("finished").isEmpty();
            assertThat(run(context, tx -> flows.find(tx, b.runId())).orElseThrow())
                .extracting(RunView::status, RunView::error, RunView::finishedAt, RunView::activation)
                .containsExactly(RunStatus.TERMINATED, "by hand", later, 1L);

            List<FlowStore.StatusCount> counts = context.transact("counting", tx -> flows.counts(tx));
            assertThat(counts).extracting(FlowStore.StatusCount::status, FlowStore.StatusCount::runs)
                .containsExactlyInAnyOrder(org.assertj.core.groups.Tuple.tuple(RunStatus.PENDING, 2L),
                    org.assertj.core.groups.Tuple.tuple(RunStatus.TERMINATED, 1L));

            assertThat(count(context, tx -> flows.purge(tx, "wf", later, 10))).as("not before").isZero();
            assertThat(count(context, tx -> flows.purge(tx, "other", later.plusSeconds(1), 10))).isZero();
            assertThat(count(context, tx -> flows.purge(tx, "wf", later.plusSeconds(1), 10))).isEqualTo(1);
            assertThat(run(context, tx -> flows.find(tx, b.runId()))).isEmpty();
            assertThat(run(context, tx -> flows.find(tx, "wf", "b"))).isEmpty();
            assertThat(run(context, tx -> flows.find(tx, a.runId()))).as("unfinished runs are kept").isPresent();
        });
    }
}
