package io.github.khopland.pgtasks.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.Work;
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
    private final Map<String, List<CompletableFuture<RunView>>> awaiting = new ConcurrentHashMap<>();
    /** Crashes a test asked for, by {@code <workflow>/<key>}: after how many checkpoints of the run's first activation. */
    private final Map<String, Integer> crashes = new ConcurrentHashMap<>();

    private final Map<String, WorkflowRegistration<?, ?>> workflows;

    FlowRunner(ExtensionContext context, Map<String, WorkflowRegistration<?, ?>> workflows) {
        this.context = context;
        this.workflows = workflows;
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
        Activation flow = new Activation(this, run, loaded.journal(), registration.workflow().getClass().getClassLoader(), crashAfter,
            cancelReason(run));
        @Nullable String encoded;
        try {
            I decoded = context.codec(ref.input()).decode(Objects.requireNonNull(run.input(), "the run's input"));
            O output = registration.workflow().run(flow, decoded);
            flow.returned();
            encoded = output == null ? null : context.codec(ref.output()).encode(output);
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
        String encoded = context.codec((Class<Object>) ref.input()).encode(input);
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
        return context.transact("Settling run " + run.runId() + " as " + status.stored(), transaction -> {
            if (!store().settle(transaction, run.runId(), run.activation(), status, output, error, now())) {
                return false;
            }
            if (!status.finished()) {
                return true;
            }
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
            return true;
        });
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
            return Decision.success();
        }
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
        CompletableFuture<RunView> future = new CompletableFuture<>();
        String id = id(workflow, key);
        awaiting.computeIfAbsent(id, ignored -> new CopyOnWriteArrayList<>()).add(future);
        var _ = future.whenComplete((run, failure) -> awaiting.computeIfPresent(id, (ignored, futures) -> {
            futures.removeIf(each -> isSame(each, future));
            return futures.isEmpty() ? null : futures;
        }));
        look(Set.of(id));
        return future;
    }

    @SuppressWarnings("ReferenceEquality") // this future, not an equal one: futures have no equality of their own
    private static boolean isSame(CompletableFuture<RunView> one, CompletableFuture<RunView> other) {
        return one == other;
    }

    /** The channel's reload: runs that finished, or anything may have, when told nothing in particular. */
    void reload(Set<String> payloads) {
        if (!awaiting.isEmpty()) {
            look(payloads.isEmpty() || payloads.contains("") ? Set.copyOf(awaiting.keySet()) : payloads);
        }
    }

    private void look(Set<String> ids) {
        List<String> wanted = new ArrayList<>(ids.stream().filter(awaiting::containsKey).toList());
        for (String id : wanted) {
            int slash = id.indexOf('/');
            Optional<RunView> run;
            try {
                run = find(id.substring(0, slash), id.substring(slash + 1));
            } catch (RuntimeException e) {
                LOGGER.debug("Couldn't look at run {} for its awaiters; looking again on the next heartbeat", id, e);
                continue;
            }
            run.filter(found -> found.status().finished()).ifPresent(found -> {
                List<CompletableFuture<RunView>> futures = awaiting.get(id);
                if (futures != null) {
                    futures.forEach(future -> future.complete(found));
                }
            });
        }
    }
}
