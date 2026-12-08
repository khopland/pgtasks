package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.PayloadContext;
import io.github.khopland.pgtasks.PayloadShreddedException;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.Work;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.engine.extension.Awaiters;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** What {@link Flows} keeps per engine it is installed in: the store, the activations' driver, and the awaiters. */
final class FlowRunner {

    /** The statuses a driver task activates a run from. */
    static final Set<RunStatus> ACTIVATABLE = Set.of(RunStatus.PENDING, RunStatus.RUNNING, RunStatus.WAITING, RunStatus.COMPENSATING,
        RunStatus.STUCK);

    private static final Logger LOGGER = LoggerFactory.getLogger(FlowRunner.class);

    private final ExtensionContext context;
    private volatile @Nullable FlowStore store;
    private volatile ExtensionContext.@Nullable Channel channel;
    /** Who awaits which run, by {@code <workflow>/<key>}. */
    private final Awaiters<String, RunView> awaiters = new Awaiters<>(this::finishedRuns);
    /** Crashes a test asked for, by {@code <workflow>/<key>}: after how many checkpoints of the run's first activation. */
    private final Map<String, Integer> crashes = new ConcurrentHashMap<>();

    private final Map<String, WorkflowRegistration<?, ?>> workflows;
    private final List<FlowListener> listeners;

    FlowRunner(ExtensionContext context, Map<String, WorkflowRegistration<?, ?>> workflows, List<FlowListener> listeners) {
        this.context = context;
        this.workflows = workflows;
        this.listeners = listeners;
    }

    /** Tells each listener, logging what one throws. */
    void tell(java.util.function.Consumer<FlowListener> what) {
        for (FlowListener listener : listeners) {
            try {
                what.accept(listener);
            } catch (RuntimeException e) {
                LOGGER.warn("Flow listener {} threw", listener, e);
            }
        }
    }

    ExtensionContext context() {
        return context;
    }

    FlowStore store() {
        FlowStore made = store;
        if (made == null) {
            made = context.capability(FlowStore.class);
            store = made;
        }
        return made;
    }

    void channel(ExtensionContext.Channel channel) {
        this.channel = channel;
    }

    Instant now() {
        return context.clock().instant();
    }

    static String id(String workflow, String key) {
        return workflow + "/" + key;
    }

    /**
     * Encodes a value of a run (its input, output, a step's result, a signal) with the engine's
     * codec for its type, and the run's {@link PayloadContext}: its driver topic and key, so a codec
     * that encrypts by subject picks the same key for all of a run's values.
     */
    <T> String encode(Class<T> type, T value, String workflow, String key) {
        return PayloadContext.of("flow." + workflow, key).call(() -> context.codec(type).encode(value));
    }

    Optional<RunView> find(String workflow, String key) {
        return context.transact("Reading run " + id(workflow, key), transaction -> store().find(transaction, workflow, key));
    }

    void crashAfter(String workflow, String key, int checkpoints) {
        crashes.put(id(workflow, key), checkpoints);
    }

    /** Runs one activation of the run the driver task names; see {@link Flows}. */
    <I, O> Decision drive(WorkflowRegistration<I, O> registration, Work<String> work) {
        WorkflowRef<I, O> ref = registration.ref();
        String key = work.identifier();
        record Loaded(RunView run, List<EventView> journal) {
        }
        Loaded loaded = context.transact("Activating run " + id(ref.name(), key), transaction -> {
            Optional<RunView> run = store().activate(transaction, ref.name(), key, ACTIVATABLE, now());
            return run.isEmpty() ? null : new Loaded(run.get(), store().journal(transaction, run.get().runId()));
        });
        if (loaded == null) {
            return Decision.filtered("No unfinished run " + id(ref.name(), key));
        }
        RunView run = loaded.run();
        if (run.version() < registration.options().minRunVersion()) {
            // This node's code dropped what runs of this version need: one that still has it may take the run.
            return waits(run, "a node that runs version " + run.version() + " of " + ref.name(), now().plus(VERSION_RECHECK));
        }
        int crashAfter = run.activation() == 1 ? crashes.getOrDefault(id(ref.name(), key), 0) : 0;
        tell(listener -> listener.activated(run, loaded.journal().size()));
        Activation flow = new Activation(this, run, loaded.journal(), registration.workflow().getClass().getClassLoader(), crashAfter,
            cancelReason(run));
        return activate(registration, flow, run);
    }

    private <I, O> Decision activate(WorkflowRegistration<I, O> registration, Activation flow, RunView run) {
        WorkflowRef<I, O> ref = registration.ref();
        @Nullable String encoded;
        try {
            I decoded = context.codec(ref.input()).decode(Objects.requireNonNull(run.input(), "the run's input"));
            O output = registration.workflow().run(flow, decoded);
            flow.returned();
            encoded = output == null ? null : encode(ref.output(), output, ref.name(), run.runKey());
        } catch (Throwable thrown) {
            return ended(ref, flow, run, thrown);
        }
        CancelledException cancelled = flow.cancellation();
        if (cancelled != null) {
            // The workflow caught it and returned: cancelled all the same.
            return compensated(ref, flow, run, RunStatus.CANCELLED, Objects.requireNonNull(cancelled.getMessage()));
        }
        return settle(run, RunStatus.COMPLETED, encoded, null) ? Decision.success() : fenced(run);
    }

    /** How long a node that can't run a run's version leaves it before it, or another node, looks again. */
    static final Duration VERSION_RECHECK = Duration.ofMinutes(1);

    /** The registration of a workflow this node runs. */
    WorkflowRegistration<?, ?> registration(WorkflowRef<?, ?> workflow) {
        WorkflowRegistration<?, ?> registration = workflows.get(workflow.name());
        if (registration == null || !registration.ref().equals(workflow)) {
            throw new IllegalArgumentException("Workflow " + workflow + " isn't registered on this node, with these types");
        }
        return registration;
    }

    /** Why the run is to stop: asked to, or past its deadline; null if it isn't. */
    private @Nullable String cancelReason(RunView run) {
        if (run.cancelRequested() != null) {
            return run.cancelRequested();
        }
        Instant deadline = run.deadline();
        return deadline != null && !now().isBefore(deadline) ? "its deadline passed at " + deadline : null;
    }

    /** The workflow threw, or an activation ended from inside it: what becomes of the run and its driver task. */
    private Decision ended(WorkflowRef<?, ?> ref, Activation flow, RunView run, Throwable thrown) {
        Decision interrupted = interrupted(ref, flow, run);
        if (interrupted != null) {
            return interrupted;
        }
        if (thrown instanceof Error error) {
            throw error;
        }
        Optional<PayloadShreddedException> shredded = PayloadShreddedException.in(thrown);
        if (shredded.isPresent()) {
            // Its input or what it journaled can't be read any more, now or on a retry: it ends here.
            // Compensations would need the same values, so none run.
            return settle(run, RunStatus.FAILED, null, "The run's data is shredded: " + shredded.get().getMessage())
                ? Decision.success() : fenced(run);
        }
        CancelledException cancelled = flow.cancellation();
        if (cancelled != null) {
            return compensated(ref, flow, run, RunStatus.CANCELLED, Objects.requireNonNull(cancelled.getMessage()));
        }
        return compensated(ref, flow, run, RunStatus.FAILED, Errors.describe(thrown));
    }

    /** What becomes of an activation a call ended (a wait, a stop, a mismatch), or null if none did. */
    private @Nullable Decision interrupted(WorkflowRef<?, ?> ref, Activation flow, RunView run) {
        FlowInterrupt stop = flow.interrupt();
        if (stop != null && stop.reason() == FlowInterrupt.Reason.WAIT) {
            return waits(run, Objects.requireNonNull(stop.waitingFor()), stop.wakeAt());
        }
        if (stop != null && stop.reason() == FlowInterrupt.Reason.CONTINUE) {
            return continued(ref, run, Objects.requireNonNull(stop.input()));
        }
        if (stop != null) {
            // Ended from inside a call, whatever the workflow made of it: tried again from the journal.
            if (stop.reason() != FlowInterrupt.Reason.CRASH) {
                LOGGER.warn("Activation {} of run {} ({}/{}) stopped: {}", run.activation(), run.runId(), run.workflow(), run.runKey(),
                    stop.getMessage());
            }
            return Decision.failed(stop);
        }
        NonDeterminismException mismatch = flow.nonDeterminism();
        if (mismatch == null) {
            return null;
        }
        String cancelReason = cancelReason(run);
        if (cancelReason != null) {
            // Stuck, or as good as: cancelling it ends it, without its code having to get anywhere.
            return settle(run, RunStatus.CANCELLED, null, "The run was cancelled: " + cancelReason) ? Decision.success() : fenced(run);
        }
        if (!settle(run, RunStatus.STUCK, null, Errors.describe(mismatch))) {
            return fenced(run);
        }
        LOGGER.error("{}; its driver task is dead-lettered until the code is fixed and it is revived", mismatch.getMessage());
        return Decision.failed(mismatch);
    }

    /**
     * The workflow failed or was cancelled: runs its compensations, if it registered any, then ends
     * the run so, or {@link RunStatus#COMPENSATION_FAILED} if one failed after its retries.
     */
    private Decision compensated(WorkflowRef<?, ?> ref, Activation flow, RunView run, RunStatus status, String error) {
        if (flow.compensates()) {
            if (!settle(run, RunStatus.COMPENSATING, null, error)) {
                return fenced(run);
            }
            StepFailedException failed;
            try {
                failed = flow.compensate();
            } catch (Throwable thrown) {
                Decision interrupted = interrupted(ref, flow, run);
                if (interrupted != null) {
                    return interrupted;
                }
                if (thrown instanceof Error stop) {
                    throw stop;
                }
                failed = null;
                error = error + "; compensating threw " + Errors.describe(thrown);
                status = RunStatus.COMPENSATION_FAILED;
            }
            if (failed != null) {
                return settle(run, RunStatus.COMPENSATION_FAILED, null, error + "; then " + failed.getMessage()) ? Decision.success() : fenced(run);
            }
        }
        return settle(run, status, null, error) ? Decision.success() : fenced(run);
    }

    /** The workflow continues as new: its journal cleared, its input replaced, and a driver task to run it again. */
    private Decision continued(WorkflowRef<?, ?> ref, RunView run, Object input) {
        if (!ref.input().isInstance(input)) {
            String error = "continueAsNew was given a " + input.getClass().getName() + ", but " + ref.name() + " takes a " + ref.input().getName();
            return settle(run, RunStatus.FAILED, null, error) ? Decision.success() : fenced(run);
        }
        @SuppressWarnings("unchecked")
        String encoded = encode((Class<Object>) ref.input(), input, ref.name(), run.runKey());
        boolean ours = context.transact("Continuing run " + run.runId() + " as new", transaction -> {
            if (!store().restart(transaction, run.runId(), run.activation(), encoded, now())) {
                return false;
            }
            context.tasks(transaction).push(Flows.topic(ref), Insertion.APPEND, Creation.of(run.runKey(), ""));
            return true;
        });
        return ours ? Decision.success() : fenced(run);
    }

    /**
     * Moves the run to a status as its activation ends, and tells awaiters on every node once that
     * commits: false, writing nothing, if a later activation has the run. A finished child tells its
     * parent; a run that ends without completing cancels its unfinished children.
     */
    private boolean settle(RunView run, RunStatus status, @Nullable String output, @Nullable String error) {
        Instant now = now();
        boolean ours = context.transact("Settling run " + run.runId() + " as " + status.stored(), transaction -> {
            if (!store().settle(transaction, run.runId(), run.activation(), status, output, error, now)) {
                return false;
            }
            if (status.finished()) {
                ended(transaction, run, status, output, error);
            }
            return true;
        });
        if (ours) {
            tell(listener -> listener.settled(run, status, now));
        }
        return ours;
    }

    /** What a run's end sets off, in its transaction: its parent told, its children cancelled, its awaiters told. */
    private void ended(StoreTransaction transaction, RunView run, RunStatus status, @Nullable String output, @Nullable String error)
        throws Exception {
        {
            Long parent = run.parentRunId();
            if (parent != null) {
                toParent(transaction, run.workflow(), run.runKey(), parent, status, output, error, true);
            }
            if (status != RunStatus.COMPLETED) {
                for (RunView child : store().children(transaction, run.runId())) {
                    store().cancel(transaction, child.workflow(), child.runKey(), "its parent run " + id(run.workflow(), run.runKey()) + " ended "
                        + status, now());
                    wake(transaction, child.workflow(), child.runKey());
                }
            }
            ExtensionContext.Channel finished = channel;
            if (finished != null) {
                String id = id(run.workflow(), run.runKey());
                finished.send(transaction, id.length() > 4_000 ? "" : id);
            }
        }
    }

    // --- what operators do

    /**
     * The payload type of a signal an operator typed: text in the format of the signal's codec, kept
     * as the engine's codec for strings stores text (encrypted, if it encrypts), until the run takes
     * it and journals it as the signal's own codec stores such text.
     */
    static final String OPERATOR_SIGNAL = "operator";

    /** Sends a run a signal an operator typed: its payload as the signal's codec reads it, such as JSON. */
    void signal(RunView run, String name, String payload, @Nullable String dedupKey) {
        SignalRef.of(name, String.class);
        context.transact("Signalling run " + run.runId(), transaction -> {
            String stored = PayloadContext.of("flow." + run.workflow(), run.runKey()).call(() -> context.codec(String.class).encodeText(payload));
            store().signal(transaction, run.workflow(), run.runKey(), name, stored, OPERATOR_SIGNAL, dedupKey, now());
            wake(transaction, run.workflow(), run.runKey());
            return null;
        });
    }

    /** Cancels a run for an operator, as {@link FlowWriter#cancel} does. */
    void cancel(RunView run, String reason) {
        context.transact("Cancelling run " + run.runId(), transaction -> {
            store().cancel(transaction, run.workflow(), run.runKey(), Errors.cut(reason), now());
            wake(transaction, run.workflow(), run.runKey());
            return null;
        });
    }

    /** Deletes the runs of a workflow that finished before this time, a batch at a time: how many. */
    int purge(String workflow, Instant before) {
        int purged = 0;
        while (true) {
            int batch = context.transact("Purging finished runs of " + workflow, transaction -> store().purge(transaction, workflow, before, PURGE_BATCH));
            purged += batch;
            if (batch < PURGE_BATCH) {
                return purged;
            }
        }
    }

    private static final int PURGE_BATCH = 500;

    /**
     * Ends an unfinished run {@link RunStatus#TERMINATED} at once, without compensating: an
     * activation running it is fenced out and writes nothing more, a step running now finishes
     * but isn't journaled. Its parent is told, its children are cancelled.
     *
     * @return the run as it was, or empty if there's no unfinished run with this id
     */
    Optional<RunView> terminate(long runId, String reason) {
        Instant now = now();
        String error = Errors.cut("Terminated by an operator: " + reason);
        Optional<RunView> before = context.transact("Terminating run " + runId, transaction -> {
            Optional<RunView> run = store().terminate(transaction, runId, error, now);
            if (run.isPresent()) {
                ended(transaction, run.get(), RunStatus.TERMINATED, null, error);
            }
            return run;
        });
        before.ifPresent(run -> tell(listener -> listener.settled(run, RunStatus.TERMINATED, now)));
        return before;
    }

    /**
     * Runs a run again from its journal: a {@link RunStatus#STUCK} run once its code is fixed, a
     * {@link RunStatus#FAILED} or {@link RunStatus#COMPENSATION_FAILED} one from the step that
     * failed, which is forgotten with everything journaled after it.
     *
     * @return the run as it was
     * @throws IllegalStateException if the run isn't in one of these statuses, or failed without a failed step
     */
    RunView retry(long runId) {
        return reopen(runId, "Retrying", Set.of(RunStatus.STUCK, RunStatus.FAILED, RunStatus.COMPENSATION_FAILED), (run, journal) -> {
            if (run.status() == RunStatus.STUCK) {
                return new Reopening(Set.of(), null);
            }
            EventView failed = lastFailed(run, journal);
            Set<String> forget = new java.util.HashSet<>();
            journal.stream().filter(event -> event.ordinal() >= failed.ordinal()).forEach(event -> forget.add(event.seq()));
            return new Reopening(forget, null);
        });
    }

    /**
     * Goes on with a {@link RunStatus#COMPENSATION_FAILED} run's other compensations as if the one
     * that failed had succeeded: the operator undid by hand what it was to undo.
     *
     * @return the run as it was
     * @throws IllegalStateException if the run isn't {@link RunStatus#COMPENSATION_FAILED}, or no compensation step failed
     */
    RunView skipCompensation(long runId) {
        return reopen(runId, "Skipping the failed compensation of", Set.of(RunStatus.COMPENSATION_FAILED), (run, journal) -> {
            EventView failed = lastFailed(run, journal);
            if (failed.name() == null || !failed.name().startsWith("undo ")) {
                throw new IllegalStateException("Run " + runId + " failed at step '" + failed.name() + "', not a compensation");
            }
            return new Reopening(Set.of(), new EventView(failed.seq(), failed.ordinal(), failed.kind(), failed.name(), null, null, null, null,
                failed.attempts(), failed.startedAt(), now()));
        });
    }

    private record Reopening(Set<String> forget, @Nullable EventView replacing) {
    }

    private interface Reopen {
        Reopening plan(RunView run, List<EventView> journal);
    }

    private static EventView lastFailed(RunView run, List<EventView> journal) {
        return journal.stream().filter(EventView::failed).max(java.util.Comparator.comparingInt(EventView::ordinal))
            .orElseThrow(() -> new IllegalStateException("Run " + run.runId() + " ended " + run.status() + " without a step that failed: "
                + "nothing to run again"));
    }

    private RunView reopen(long runId, String what, Set<RunStatus> from, Reopen plan) {
        Instant now = now();
        RunView before = context.transact(what + " run " + runId, transaction -> {
            RunView run = store().find(transaction, runId).orElseThrow(() -> new IllegalArgumentException("No run " + runId));
            if (!from.contains(run.status())) {
                throw new IllegalStateException("Run " + runId + " is " + run.status() + ", not " + from);
            }
            Reopening reopening = plan.plan(run, store().journal(transaction, runId));
            RunView reopened = store().reopen(transaction, runId, from, reopening.forget(), reopening.replacing(), now)
                .orElseThrow(() -> new IllegalStateException("Run " + runId + " changed while it was being reopened; try again"));
            context.tasks(transaction).push(TopicRef.of("flow." + run.workflow(), String.class), Insertion.APPEND, Creation.of(run.runKey(), ""));
            return reopened;
        });
        if (before.status() == RunStatus.STUCK) {
            // Its dead-lettered driver task is replaced by the one just pushed.
            context.admin().discard("flow." + before.workflow(), TaskQuery.ALL.withIdentifier(before.runKey()));
        }
        tell(listener -> listener.settled(before, RunStatus.PENDING, now));
        return before;
    }

    /** Tells a parent run its child finished: a signal its {@link ChildHandle#result()} awaits, and, with {@code wake}, a driver task. */
    void toParent(StoreTransaction transaction, String workflow, String key, long parentRunId, RunStatus status, @Nullable String output,
        @Nullable String error, boolean wake) throws Exception {
        Optional<RunView> found = store().find(transaction, parentRunId);
        if (found.isEmpty() || found.get().status().finished()) {
            return;
        }
        RunView parent = found.get();
        String name = Activation.childSignal(workflow, key);
        boolean completed = status == RunStatus.COMPLETED;
        String type = completed ? (output == null ? CHILD_NULL : CHILD_COMPLETED) : status.stored();
        String payload = completed ? (output == null ? "" : output) : (error == null ? "" : error);
        store().signal(transaction, parent.workflow(), parent.runKey(), name, payload, type, name, now());
        if (wake) {
            wake(transaction, parent.workflow(), parent.runKey());
        }
    }

    private static final String CHILD_COMPLETED = "completed";
    private static final String CHILD_NULL = "completed-null";

    /** What a child's signal says: its output, or {@link ChildFailedException} if it didn't complete. */
    static <O> @Nullable O childOutcome(ExtensionContext context, WorkflowRef<?, O> workflow, String key, FlowStore.Signal done) {
        return switch (done.payloadType()) {
            case CHILD_COMPLETED -> context.codec(workflow.output()).decode(done.payload());
            case CHILD_NULL -> null;
            default -> throw new ChildFailedException(workflow.name(), key, RunStatus.ofStored(done.payloadType()), done.payload());
        };
    }

    /** Pushes a driver task that wakes a run, after the activation running now if one is. */
    private void wake(StoreTransaction transaction, String workflow, String key) {
        context.tasks(transaction).push(TopicRef.of("flow." + workflow, String.class), Insertion.SUPERSEDE, Creation.of(key, ""));
    }

    /**
     * The run waits: for a time, it is woken by its driver task coming due; for a signal alone, the
     * driver task is done, and sending the signal pushes a new one. Its deadline wakes it either way.
     */
    private Decision waits(RunView run, String waitingFor, @Nullable Instant wakeAt) {
        Instant deadline = run.deadline();
        Instant wake = deadline != null && (wakeAt == null || deadline.isBefore(wakeAt)) ? deadline : wakeAt;
        boolean ours = context.transact("Run " + run.runId() + " waits for " + waitingFor,
            transaction -> store().waiting(transaction, run.runId(), run.activation(), waitingFor, wake, now()));
        if (!ours) {
            return fenced(run);
        }
        if (wake == null) {
            tell(listener -> listener.settled(run, RunStatus.WAITING, now()));
            return Decision.success();
        }
        tell(listener -> listener.settled(run, RunStatus.WAITING, now()));
        Duration delay = Duration.between(now(), wake);
        return Decision.later(delay.isNegative() ? Duration.ZERO : delay);
    }

    private static Decision fenced(RunView run) {
        return Decision.failed(new FlowInterrupt(FlowInterrupt.Reason.FENCED, "Run " + run.runId() + " has an activation after "
            + run.activation() + ": this one lost the run and stops", null));
    }

    // --- awaiting

    /** A future that completes with the run once it has finished. */
    CompletableFuture<RunView> finished(String workflow, String key) {
        return awaiters.await(id(workflow, key));
    }

    /** The channel's reload: runs that finished, or anything may have, when told nothing in particular. */
    void reload(Set<String> payloads) {
        if (payloads.isEmpty() || payloads.contains("")) {
            awaiters.lookAll();
        } else {
            awaiters.look(payloads);
        }
    }

    /** Those of the runs, by {@code <workflow>/<key>}, that have finished. */
    private Map<String, RunView> finishedRuns(Set<String> ids) {
        Map<String, RunView> finished = new HashMap<>();
        for (String id : ids) {
            int slash = id.indexOf('/');
            find(id.substring(0, slash), id.substring(slash + 1))
                .filter(found -> found.status().finished())
                .ifPresent(found -> finished.put(id, found));
        }
        return finished;
    }
}
