package io.github.khopland.pgtasks.flow;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.TaskWriter;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskRegistry;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.HousekeepingJob;
import io.github.khopland.pgtasks.engine.extension.SettingKey;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Durable workflows, as an engine extension: registers workflows, starts their runs in the
 * caller's transaction, and drives each run through activations that replay its journal. A run
 * survives crashes, deploys and restarts, and goes on where it stopped, on any node.
 *
 * <pre>{@code
 * Flows flows = Flows.of(Flows.register(ORDER_FLOW, new OrderFlow()));
 * TaskEngine engine = TaskEngine.builder().dataSource(dataSource).codecs(new JacksonPayloadCodecs()).extension(flows).build().start();
 *
 * // In the transaction that saves the order: the run exists if and only if the order commits.
 * flows.start(ORDER_FLOW, order.id(), new OrderRequest(order));
 * }</pre>
 *
 * <p>Each workflow is driven through a topic of its own, {@code flow.<name>}, holding one driver
 * task per run with the run's key as identifier, claimed one at a time per run. So the engine's
 * claiming spreads runs over the nodes, and its groups, rate limits, breaker, metrics and
 * dashboard cover them. An activation first raises the run's activation number; each checkpoint
 * after it is written only while the number is still its own, so a node that lost its claim (paused
 * past its expiry while another took the run over) writes nothing more.
 *
 * <p>A run whose workflow throws is {@link RunStatus#FAILED}, and its driver task succeeds: runs are
 * what operators look at. A run whose code no longer matches its journal is {@link RunStatus#STUCK},
 * and its driver task is dead-lettered. A failure of the store itself fails the driver task, which
 * is tried again, and the journal makes the next activation resume, not restart.
 *
 * <p>Values (inputs, outputs, step results) are encoded with the engine's codecs, so the engine
 * needs a codec for each type, usually JSON for all of them ({@code codecs(new JacksonPayloadCodecs())}).
 * On Postgres the flow tables are applied at each start with the store's schema mode
 * ({@code io/github/khopland/pgtasks/flow/db}, history in {@code flow_schema_history}).
 *
 * <p><b>Incubating.</b>
 */
public final class Flows implements Extension, FlowWriter {

    /** The header a driver task that starts a run carries. */
    static final String START = "pgtasks-flow-start";
    /** The header a driver task that brings a signal carries: the signal's name. */
    static final String SIGNAL = "pgtasks-flow-signal";
    /** The class a signal's payload was encoded from. */
    static final String SIGNAL_TYPE = "pgtasks-flow-signal-type";
    /** A signal's dedup key. */
    static final String SIGNAL_DEDUP = "pgtasks-flow-signal-dedup";
    /** The header a driver task that cancels a run carries: why. */
    static final String CANCEL = "pgtasks-flow-cancel";
    /** The channel finished runs are announced on, for awaiters on every node. */
    static final String CHANNEL = "flow";
    /**
     * How a driver task whose activation failed is retried: forever, since the journal makes it
     * resume; a run whose code no longer matches its journal is dead-lettered at once.
     */
    static final Retry DRIVER_RETRY = Retry.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever()
        .deadLetterAt(NonDeterminismException.class);

    private static final Logger LOGGER = LoggerFactory.getLogger(Flows.class);

    private final Map<String, WorkflowRegistration<?, ?>> workflows;
    private final Map<String, WorkflowRegistration<?, ?>> byTopic;
    /** One per engine this is installed in: one instance may be installed in many, as in tests. */
    private final List<FlowRunner> runners = new CopyOnWriteArrayList<>();
    private final List<FlowListener> listeners = new CopyOnWriteArrayList<>();

    private Flows(Map<String, WorkflowRegistration<?, ?>> workflows) {
        this.workflows = workflows;
        Map<String, WorkflowRegistration<?, ?>> topics = new LinkedHashMap<>();
        workflows.values().forEach(registration -> topics.put(registration.ref().topicName(), registration));
        this.byTopic = Map.copyOf(topics);
    }

    /** A workflow with its code, for {@link #of}. */
    public static <I, O> WorkflowRegistration<I, O> register(WorkflowRef<I, O> workflow, Workflow<I, O> code) {
        return WorkflowRegistration.of(workflow, code);
    }

    /** A workflow with its code and options, for {@link #of}: {@code register(ORDER, new OrderFlow(), o -> o.concurrency(16))}. */
    public static <I, O> WorkflowRegistration<I, O> register(WorkflowRef<I, O> workflow, Workflow<I, O> code,
        Consumer<WorkflowRegistration.Options.Builder> options) {
        return WorkflowRegistration.of(workflow, code, options);
    }

    /** The extension, running these workflows; see {@link #of(Collection)}. */
    public static Flows of(WorkflowRegistration<?, ?>... workflows) {
        return of(List.of(workflows));
    }

    /**
     * The extension, running these workflows on every node it is installed on.
     *
     * @throws IllegalArgumentException if two have the same name
     */
    public static Flows of(Collection<? extends WorkflowRegistration<?, ?>> workflows) {
        Map<String, WorkflowRegistration<?, ?>> byName = new LinkedHashMap<>();
        for (WorkflowRegistration<?, ?> registration : workflows) {
            Objects.requireNonNull(registration, "registration");
            if (byName.putIfAbsent(registration.ref().name(), registration) != null) {
                throw new IllegalArgumentException("Two workflows are named '" + registration.ref().name() + "'");
            }
        }
        return new Flows(Collections.unmodifiableMap(byName));
    }

    /** The workflows this node runs. */
    public List<WorkflowRegistration<?, ?>> workflows() {
        return List.copyOf(workflows.values());
    }

    @Override
    public String name() {
        return "flows";
    }

    /**
     * How long a workflow's finished runs are kept, with their journals, before the
     * {@code flow-retention} job deletes them: 30 days unless set for the workflow's topic, as
     * {@code pgtasks.topics.flow.<name>.flow.retention: 7d} in the starter. Runs that are stuck or
     * whose compensation failed aren't finished, and are kept until an operator acts.
     */
    public static final SettingKey<Duration> RETENTION = SettingKey.duration("flow.retention", Duration.ofDays(30))
        .checking(retention -> {
            if (retention.isNegative() || retention.isZero()) {
                throw new IllegalArgumentException("a retention must be positive, not " + retention);
            }
        });

    /** How often the leader runs {@code flow-retention}: hourly unless set. */
    public static final SettingKey<Duration> RETENTION_INTERVAL = SettingKey.duration("flows.retention-interval", Duration.ofHours(1))
        .checking(interval -> {
            if (interval.isNegative() || interval.isZero()) {
                throw new IllegalArgumentException("an interval must be positive, not " + interval);
            }
        });

    /** The job that deletes finished runs past their workflow's {@link #RETENTION}. */
    static final String RETENTION_JOB = "flow-retention";

    @Override
    public List<SettingKey<?>> settings() {
        return List.of(RETENTION);
    }

    @Override
    public List<SettingKey<?>> engineSettings() {
        return List.of(RETENTION_INTERVAL);
    }

    /**
     * Tells this listener what runs do on every engine this is installed in; see {@link FlowListener}.
     *
     * @return this
     */
    public Flows listener(FlowListener listener) {
        listeners.add(Objects.requireNonNull(listener, "listener"));
        return this;
    }

    /** The topic that drives a workflow's runs. */
    static TopicRef<String> topic(WorkflowRef<?, ?> workflow) {
        return TopicRef.of(workflow.topicName(), String.class);
    }

    /** Registers each workflow's driver topic, whose handler runs one activation per task. */
    @Override
    public void topics(TaskRegistry tasks, Supplier<ExtensionContext> context) {
        for (WorkflowRegistration<?, ?> registration : workflows.values()) {
            tasks.topic(topic(registration.ref()), batch -> {
                FlowRunner runner = runner(context.get());
                return batch.decide(work -> runner.drive(registration, work));
            }, options -> options
                .batchSize(1)
                .concurrency(registration.options().concurrency())
                .ordering(Ordering.SINGULAR_BY_IDENTIFIER)
                .retry(DRIVER_RETRY));
        }
    }

    @Override
    public void install(ExtensionContext context) {
        FlowRunner runner = new FlowRunner(context, workflows, listeners);
        runner.channel(context.channel(CHANNEL, runner::reload));
        // A run is written in the transaction that pushes its first driver task: the caller's.
        context.pushHook(push -> {
            WorkflowRegistration<?, ?> registration = byTopic.get(push.topic().name());
            if (registration == null) {
                return;
            }
            String workflow = registration.ref().name();
            for (Creation<?> creation : push.tasks()) {
                Map<String, String> headers = creation.headers();
                Instant now = runner.now();
                if (headers.containsKey(START)) {
                    Duration deadline = registration.options().deadline();
                    runner.store().insert(push.transaction(), new FlowStore.NewRun(workflow, creation.identifier(),
                        registration.options().version(), (String) creation.payload(), registration.ref().input().getName(),
                        deadline == null ? null : now.plus(deadline), null), now);
                }
                String signal = headers.get(SIGNAL);
                if (signal != null) {
                    runner.store().signal(push.transaction(), workflow, creation.identifier(), signal, (String) Objects.requireNonNull(creation.payload()),
                        Objects.requireNonNull(headers.get(SIGNAL_TYPE), SIGNAL_TYPE), headers.get(SIGNAL_DEDUP), now);
                }
                String cancel = headers.get(CANCEL);
                if (cancel != null) {
                    runner.store().cancel(push.transaction(), workflow, creation.identifier(), cancel, now);
                }
            }
        });
        context.onStart(() -> runner.store().prepare());
        context.job(HousekeepingJob.leader(RETENTION_JOB, context.setting(RETENTION_INTERVAL), () -> retain(runner)));
        context.operatorView(new FlowsView(this));
        context.operatorView(new FlowsView.Runs(this));
        runners.add(runner);
    }

    /** Deletes each workflow's finished runs past its retention: what {@code flow-retention} does. */
    void retain() {
        retain(runner());
    }

    private void retain(FlowRunner runner) {
        for (WorkflowRegistration<?, ?> registration : workflows.values()) {
            Duration retention = runner.context().topicSetting(topic(registration.ref()), RETENTION).orElse(RETENTION.defaultValue());
            int purged = runner.purge(registration.ref().name(), runner.now().minus(retention));
            if (purged > 0) {
                LOGGER.info("Deleted {} runs of {} that finished more than {} ago", purged, registration.ref().name(), retention);
            }
        }
    }

    /** The runner of the engine the context belongs to. */
    @SuppressWarnings("ReferenceEquality") // this engine's context, not an equal one
    private FlowRunner runner(ExtensionContext context) {
        for (FlowRunner runner : runners) {
            if (runner.context() == context) {
                return runner;
            }
        }
        throw new IllegalStateException("Flows isn't installed in this engine");
    }

    /** The runner of the engine this was installed in, for the API: the first, if several. */
    FlowRunner runner() {
        if (runners.isEmpty()) {
            throw new IllegalStateException("Flows isn't installed in an engine: add it with TaskEngineBuilder.extension");
        }
        return runners.getFirst();
    }

    // --- starting runs

    /**
     * Starts a run in the caller's transaction, as {@link io.github.khopland.pgtasks.Tasks#push}
     * joins it; see {@link FlowWriter#start}.
     */
    @Override
    public <I, O> RunHandle<O> start(WorkflowRef<I, O> workflow, String key, I input) {
        FlowRunner runner = runner();
        return start(runner, runner.context().tasks(), workflow, key, input);
    }

    /** Signals the run in the caller's transaction; see {@link FlowWriter#signal}. */
    @Override
    public <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload) {
        new Writer(() -> runner().context().tasks()).signal(workflow, key, signal, payload);
    }

    /** Signals the run in the caller's transaction, once per dedup key; see {@link FlowWriter#signal}. */
    @Override
    public <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload, String dedupKey) {
        new Writer(() -> runner().context().tasks()).signal(workflow, key, signal, payload, dedupKey);
    }

    /** Cancels the run in the caller's transaction; see {@link FlowWriter#cancel}. */
    @Override
    public void cancel(WorkflowRef<?, ?> workflow, String key, String reason) {
        new Writer(() -> runner().context().tasks()).cancel(workflow, key, reason);
    }

    /** Starts, signals and cancels runs in the transaction of this connection. */
    public FlowWriter on(Connection connection) {
        Objects.requireNonNull(connection, "connection");
        return new Writer(() -> runner().context().tasks().on(connection));
    }

    /** Starts, signals and cancels runs each in a transaction of its own, committed before the call returns. */
    public FlowWriter independently() {
        return new Writer(() -> runner().context().tasks().independently());
    }

    /** A writer pushing driver tasks with the task writer it is given. */
    private final class Writer implements FlowWriter {

        private final Supplier<TaskWriter> tasks;

        Writer(Supplier<TaskWriter> tasks) {
            this.tasks = tasks;
        }

        @Override
        public <I, O> RunHandle<O> start(WorkflowRef<I, O> workflow, String key, I input) {
            return Flows.this.start(runner(), tasks.get(), workflow, key, input);
        }

        @Override
        public <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload) {
            send(workflow, key, signal, payload, null);
        }

        @Override
        public <T> void signal(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload, String dedupKey) {
            send(workflow, key, signal, payload, Objects.requireNonNull(dedupKey, "dedupKey"));
        }

        private <T> void send(WorkflowRef<?, ?> workflow, String key, SignalRef<T> signal, T payload, @Nullable String dedupKey) {
            Objects.requireNonNull(signal, "signal");
            Objects.requireNonNull(payload, "payload");
            registered(workflow);
            String encoded = runner().encode(signal.type(), payload, workflow.name(), Objects.requireNonNull(key, "key"));
            Creation<String> creation = Creation.of(Objects.requireNonNull(key, "key"), encoded).withHeader(SIGNAL, signal.name())
                .withHeader(SIGNAL_TYPE, payload.getClass().getName());
            wake(workflow, dedupKey == null ? creation : creation.withHeader(SIGNAL_DEDUP, dedupKey));
        }

        @Override
        public void cancel(WorkflowRef<?, ?> workflow, String key, String reason) {
            Objects.requireNonNull(reason, "reason");
            registered(workflow);
            wake(workflow, Creation.of(Objects.requireNonNull(key, "key"), "").withHeader(CANCEL, Errors.cut(reason)));
        }

        /**
         * Pushes a driver task that wakes the run: in place of one waiting for a time, or after the
         * activation running now, which may not have seen what this brings.
         */
        private void wake(WorkflowRef<?, ?> workflow, Creation<String> creation) {
            tasks.get().push(topic(workflow), Insertion.SUPERSEDE, creation);
        }
    }

    private void registered(WorkflowRef<?, ?> workflow) {
        WorkflowRegistration<?, ?> registration = workflows.get(Objects.requireNonNull(workflow, "workflow").name());
        if (registration == null || !registration.ref().equals(workflow)) {
            throw new IllegalArgumentException("Workflow " + workflow + " isn't registered on this node, with these types");
        }
    }

    private <I, O> RunHandle<O> start(FlowRunner runner, TaskWriter writer, WorkflowRef<I, O> workflow, String key, I input) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(input, "input");
        registered(workflow);
        String encoded = runner.encode(workflow.input(), input, workflow.name(), key);
        writer.push(topic(workflow), Insertion.APPEND, Creation.of(key, encoded).withHeader(START, "1").withDedupKey("start:" + key));
        return new RunHandle<>(runner, workflow, key);
    }

    // --- looking at runs

    /** A handle on the run of this workflow with this key, started or not. */
    public <O> RunHandle<O> handle(WorkflowRef<?, O> workflow, String key) {
        return new RunHandle<>(runner(), workflow, key);
    }

    /** The run with this id. */
    public Optional<RunView> run(long runId) {
        FlowRunner runner = runner();
        return runner.context().transact("Reading run " + runId, transaction -> runner.store().find(transaction, runId));
    }

    /** The run of the workflow with this name that was started with this key. */
    public Optional<RunView> run(String workflow, String key) {
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(key, "key");
        FlowRunner runner = runner();
        return runner.context().transact("Reading run " + workflow + "/" + key, transaction -> runner.store().find(transaction, workflow, key));
    }

    /** The runs that match, newest first, at most {@code limit}. */
    public List<RunView> runs(RunQuery query, int limit) {
        Objects.requireNonNull(query, "query");
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1, not " + limit);
        }
        FlowRunner runner = runner();
        return runner.context().transact("Listing runs", transaction -> runner.store().runs(transaction, query, limit));
    }

    /**
     * How many runs of each workflow are in each status but {@link RunStatus#COMPLETED}, kept
     * until {@link #RETENTION} passes, with when the one longest in it got there.
     */
    public List<StatusCount> counts() {
        FlowRunner runner = runner();
        return runner.context().transact("Counting runs", transaction -> runner.store().counts(transaction)).stream()
            .map(count -> new StatusCount(count.workflow(), count.status(), count.runs(), count.oldest())).toList();
    }

    /**
     * How many runs of each workflow registered here finished at or after a time, by how they
     * finished and the hour they finished in: what the workflows got through. Finished runs are
     * kept for {@link #RETENTION}, so a time further back counts only those still kept.
     */
    public List<FinishedCount> finished(Instant since) {
        Objects.requireNonNull(since, "since");
        FlowRunner runner = runner();
        Set<String> workflows = workflows().stream().map(registration -> registration.ref().name()).collect(Collectors.toSet());
        if (workflows.isEmpty()) {
            return List.of();
        }
        return runner.context().transact("Counting finished runs", transaction -> runner.store().finished(transaction, workflows, since)).stream()
            .map(count -> new FinishedCount(count.workflow(), count.status(), Instant.ofEpochSecond(count.hour() * 3600), count.runs())).toList();
    }

    /**
     * How many runs of a workflow finished in a status in an hour.
     *
     * @param workflow the workflow's name
     * @param status   how they finished: {@link RunStatus#finished() a final status}
     * @param hour     the start of the hour they finished in
     * @param runs     how many
     */
    public record FinishedCount(String workflow, RunStatus status, Instant hour, long runs) {
    }

    /**
     * How many runs of a workflow are in a status.
     *
     * @param workflow the workflow's name
     * @param status   the status
     * @param runs     how many runs are in it
     * @param oldest   when the one longest in it last changed
     */
    public record StatusCount(String workflow, RunStatus status, long runs, Instant oldest) {
    }

    // --- what operators do

    /**
     * Ends an unfinished run {@link RunStatus#TERMINATED} at once, without compensating: for a run
     * stuck or whose compensation failed, or one that must stop now. An activation running it is
     * fenced out and writes nothing more; a step running now finishes, but isn't journaled. Its
     * parent is told; its children are cancelled.
     *
     * @return the run as it was, or empty if there's no unfinished run with this id
     */
    public Optional<RunView> terminate(long runId, String reason) {
        return runner().terminate(runId, Objects.requireNonNull(reason, "reason"));
    }

    /**
     * Runs a run again from its journal: a {@link RunStatus#STUCK} run once its code is fixed
     * (its dead-lettered driver task is discarded for a new one), a {@link RunStatus#FAILED} or
     * {@link RunStatus#COMPENSATION_FAILED} one from the step that failed last, which runs again:
     * it and everything journaled after it, compensations included, are forgotten.
     *
     * @return the run as it was
     * @throws IllegalStateException if the run is in another status, or failed without a step that failed
     */
    public RunView retry(long runId) {
        return runner().retry(runId);
    }

    /**
     * Goes on with a {@link RunStatus#COMPENSATION_FAILED} run's other compensations as if the one
     * that failed had succeeded, once an operator has undone by hand what it was to undo. The run
     * then ends as it was to: failed or cancelled.
     *
     * @return the run as it was
     * @throws IllegalStateException if the run is in another status
     */
    public RunView skipCompensation(long runId) {
        return runner().skipCompensation(runId);
    }

    /** A run's journal, in the order the code made its calls. */
    public List<EventView> journal(long runId) {
        FlowRunner runner = runner();
        return runner.context().transact("Reading the journal of run " + runId, transaction -> runner.store().journal(transaction, runId))
            .stream().sorted((left, right) -> Seqs.ORDER.compare(left.seq(), right.seq())).toList();
    }
}
