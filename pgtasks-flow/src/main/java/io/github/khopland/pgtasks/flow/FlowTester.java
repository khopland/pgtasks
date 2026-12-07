package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskEngineBuilder;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.spi.ManualClock;

/**
 * Runs workflows in an engine on the in-memory store with a {@link ManualClock}, for an
 * application's tests: start runs, run them until nothing more can, signal them, move the clock
 * past their timers, and look at their journals. Needs pgtasks-memory on the test class path.
 *
 * <pre>{@code
 * try (FlowTester flows = FlowTester.of(Flows.of(Flows.register(ORDER, new OrderFlow(inventory))),
 *         engine -> engine.codecs(new JacksonPayloadCodecs()))) {
 *     RunView run = flows.run(ORDER, "order-1", request);
 *     assertThat(run.status()).isEqualTo(RunStatus.COMPLETED);
 *     assertThat(flows.steps(run)).containsExactly("reserve", "charge");
 *     flows.crashAfterEachStep(ORDER, request);    // the workflow resumes the same after a crash anywhere
 *
 *     RunHandle<Receipt> big = flows.start(ORDER, "order-2", bigRequest);
 *     flows.runUntilIdle();                         // waits for approval, up to 3 days
 *     flows.signal(ORDER, "order-2", APPROVAL, new Approval("ana"));
 *     assertThat(flows.view(big).status()).isEqualTo(RunStatus.COMPLETED);
 * }
 * }</pre>
 */
public final class FlowTester implements AutoCloseable {

    private static final Set<String> VARYING = Set.of("now", "uuid", "random");

    private final Flows flows;
    private final TaskEngine engine;
    private final ManualClock clock;
    private int crashRuns;

    private FlowTester(Flows flows, TaskEngine engine, ManualClock clock) {
        this.flows = flows;
        this.engine = engine;
        this.clock = clock;
    }

    /** A tester running these workflows, with an engine needing nothing more: one whose values are all strings. */
    public static FlowTester of(Flows flows) {
        return of(flows, builder -> { });
    }

    /**
     * A tester running these workflows in an engine set up further by {@code engine}, such as with
     * codecs ({@code engine.codecs(new JacksonPayloadCodecs())}) or the topics its steps push to.
     * The engine is started.
     */
    public static FlowTester of(Flows flows, Consumer<TaskEngineBuilder> engine) {
        Objects.requireNonNull(flows, "flows");
        ManualClock clock = ManualClock.startingNow();
        TaskEngineBuilder builder = TaskEngine.builder().store(new InMemoryTaskStore(clock)).node("flow-tester").extension(flows);
        engine.accept(builder);
        return new FlowTester(flows, builder.build().start(), clock);
    }

    /** The engine the workflows run in. */
    public TaskEngine engine() {
        return engine;
    }

    /** The flows under test. */
    public Flows flows() {
        return flows;
    }

    /** The store's clock. */
    public ManualClock clock() {
        return clock;
    }

    /**
     * Moves the clock forward, as if this much time passed, and runs what came due: timers, await
     * timeouts, steps' next attempts, deadlines.
     *
     * @return the new time
     */
    public Instant advance(Duration duration) {
        Instant now = TaskTester.of(engine).advance(duration);
        runUntilIdle();
        return now;
    }

    /** Starts a run in a transaction of its own; {@link #runUntilIdle()} runs it. */
    public <I, O> RunHandle<O> start(WorkflowRef<I, O> workflow, String key, I input) {
        return flows.independently().start(workflow, key, input);
    }

    /** Signals a run in a transaction of its own, and runs what it woke; see {@link FlowWriter#signal}. */
    public <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload) {
        flows.independently().signal(workflow, key, signal, payload);
        runUntilIdle();
    }

    /** Cancels a run in a transaction of its own, and runs what it woke; see {@link FlowWriter#cancel}. */
    public void cancel(WorkflowRef<?, ?> workflow, String key, String reason) {
        flows.independently().cancel(workflow, key, reason);
        runUntilIdle();
    }

    /**
     * Runs every run that can go on now, until none can, without moving the clock: runs that
     * wait for a time or a signal are left waiting.
     */
    public void runUntilIdle() {
        TaskTester.of(engine).awaitIdle();
    }

    /**
     * Runs every workflow's runs until none can go on, jumping the clock past every timer, await
     * timeout, step retry and retry of a failed activation on the way: only runs that wait for a
     * signal with no timeout are left waiting.
     */
    public void runToEnd() {
        TaskTester tester = TaskTester.of(engine);
        for (WorkflowRegistration<?, ?> registration : flows.workflows()) {
            tester.drain(Flows.topic(registration.ref()));
        }
    }

    /**
     * Starts a run, runs it as far as it goes now ({@link #runUntilIdle()}), and returns it as it
     * is then: finished, or waiting.
     */
    public <I, O> RunView run(WorkflowRef<I, O> workflow, String key, I input) {
        RunHandle<O> handle = start(workflow, key, input);
        runUntilIdle();
        return handle.view().orElseThrow();
    }

    /** Starts a run, runs it to its end ({@link #runToEnd()}), and returns it as it is then. */
    public <I, O> RunView runToEnd(WorkflowRef<I, O> workflow, String key, I input) {
        RunHandle<O> handle = start(workflow, key, input);
        runToEnd();
        return handle.view().orElseThrow();
    }

    /** The run as stored now. */
    public RunView view(RunHandle<?> run) {
        return run.view().orElseThrow(() -> new AssertionError("No " + run));
    }

    /** A run's journal, in the order its code made the calls. */
    public List<EventView> journal(RunView run) {
        return flows.journal(run.runId());
    }

    /** How many signals a run was sent that no await consumed yet. */
    public int pendingSignals(RunView run) {
        FlowRunner runner = flows.runner();
        return runner.context().transact("Counting the signals of run " + run.runId(),
            transaction -> runner.store().pendingSignals(transaction, run.runId()));
    }

    /** The names of the steps a run journaled, in order. */
    public List<String> steps(RunView run) {
        return journal(run).stream().filter(event -> event.kind().equals("step")).map(EventView::name).map(Objects::requireNonNull).toList();
    }

    /**
     * Shows a workflow resumes the same however it is interrupted: runs it once as it is, then once
     * per checkpoint that run wrote, crashing the first activation right after that checkpoint, as if
     * the node died there. Each run goes to its end as {@link #runToEnd()} takes it, past timers and
     * timeouts. Each must end like the first: the same status, the same journal
     * (kinds and names), and, unless it journals times or random values, the same output. What
     * {@link Flow#transact} wrote commits once whatever the crash; check your own tables for it.
     *
     * @return how many crashes it tried
     * @throws AssertionError if a run ended differently
     */
    public <I, O> int crashAfterEachStep(WorkflowRef<I, O> workflow, I input) {
        int round = ++crashRuns;
        RunView reference = runToEnd(workflow, "crash-test-" + round + "-reference", input);
        if (!reference.status().finished()) {
            throw new AssertionError("The reference run didn't finish: " + reference);
        }
        List<EventView> expected = journal(reference);
        boolean varying = expected.stream().anyMatch(event -> VARYING.contains(event.kind()));
        for (int checkpoint = 1; checkpoint <= expected.size(); checkpoint++) {
            String key = "crash-test-" + round + "-after-" + checkpoint;
            flows.runner().crashAfter(workflow.name(), key, checkpoint);
            RunView crashed = runToEnd(workflow, key, input);
            String what = "The run crashed after checkpoint " + checkpoint + " of " + expected.size();
            if (crashed.activation() < 2) {
                throw new AssertionError(what + " wasn't activated again: " + crashed);
            }
            if (crashed.status() != reference.status()) {
                throw new AssertionError(what + " is " + crashed.status() + ", not " + reference.status() + ": " + crashed.error());
            }
            List<String> shape = shape(journal(crashed));
            if (!shape.equals(shape(expected))) {
                throw new AssertionError(what + " journaled " + shape + ", not " + shape(expected));
            }
            if (!varying && !Objects.equals(crashed.output(), reference.output())) {
                throw new AssertionError(what + " returned " + crashed.output() + ", not " + reference.output());
            }
        }
        return expected.size();
    }

    /**
     * Replays a run's journal through the workflow's code as this tester has it, without doing
     * anything new: the code runs until it returns, or until it would do what the journal doesn't
     * have (a step, a wait) and stops there. So a run exported from production ({@link Flows#run}
     * and {@link Flows#journal}, records to keep as JSON) shows whether a change to the code still
     * matches the runs in flight, before it is deployed. Nothing is written; the run needn't exist
     * here.
     *
     * @return how many events of the journal the code came to
     * @throws AssertionError with the {@link NonDeterminismException} as its cause if the code no longer matches the journal
     */
    public <I, O> int replay(WorkflowRef<I, O> workflow, RunView run, List<EventView> journal) {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(journal, "journal");
        FlowRunner runner = flows.runner();
        @SuppressWarnings("unchecked")
        WorkflowRegistration<I, O> registration = (WorkflowRegistration<I, O>) runner.registration(workflow);
        Activation flow = new Activation(runner, run, journal, registration.workflow().getClass().getClassLoader(), 0, null);
        flow.replayOnly();
        try {
            I input = runner.context().codec(workflow.input()).decode(Objects.requireNonNull(run.input(), "the run's input"));
            registration.workflow().run(flow, input);
            flow.returned();
        } catch (Throwable thrown) {
            if (flow.interrupt() == null && flow.nonDeterminism() == null && flow.compensates()) {
                try {
                    var _ = flow.compensate();
                } catch (Throwable ignored) {
                    // What ended the compensations is what the activation remembers, checked below.
                }
            }
        }
        NonDeterminismException mismatch = flow.nonDeterminism();
        if (mismatch != null) {
            throw new AssertionError("Run " + run.runId() + " doesn't replay: " + mismatch.getMessage(), mismatch);
        }
        return flow.consumed();
    }

    private static List<String> shape(List<EventView> journal) {
        return journal.stream().map(event -> event.seq() + " " + event.kind() + (event.name() == null ? "" : " " + event.name())
            + (event.failed() ? " failed" : "")).toList();
    }

    /** Stops the engine. */
    @Override
    public void close() {
        engine.close();
    }
}
