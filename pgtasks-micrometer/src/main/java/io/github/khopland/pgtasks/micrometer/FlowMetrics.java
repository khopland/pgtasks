package io.github.khopland.pgtasks.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.pgtasks.flow.EventView;
import io.github.khopland.pgtasks.flow.FlowListener;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.RunStatus;
import io.github.khopland.pgtasks.flow.RunView;
import io.github.khopland.pgtasks.flow.WorkflowRegistration;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.MeterBinder;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Metrics of the workflows a node runs ({@code pgtasks-flow}), tagged {@code workflow}. What runs
 * do is counted on the node that does it, from a {@link FlowListener}; how many runs wait or are
 * stuck is read from the store, the same on every node, at most once per {@code refresh}.
 *
 * <ul>
 *   <li>{@value #RUNS}: runs that ended, or need an operator, tagged {@code status}: completed,
 *       failed, cancelled, terminated, stuck, compensation_failed.</li>
 *   <li>{@value #RUN_DURATION}: from a run's start to its end, tagged {@code status}.</li>
 *   <li>{@value #STEP_DURATION}: from a step's first attempt to its journaling, retries included,
 *       tagged {@code step} and {@code outcome} (success or failure). Step names are fixed in the
 *       code, as replay needs them to be.</li>
 *   <li>{@value #STEP_FAILURES}: steps that failed after their last attempt, tagged {@code step}.</li>
 *   <li>{@value #REPLAY_EVENTS}: how many journal events each activation replays; a run whose
 *       activations replay thousands should continue as new.</li>
 *   <li>{@value #WAITING}: runs waiting for a time, a signal or a child.</li>
 *   <li>{@value #NEEDS_OPERATOR}: runs stuck or whose compensation failed. Alert when it is above 0:
 *       they wait for an operator.</li>
 * </ul>
 *
 * Activations are driver tasks, so {@link TaskMetrics} and {@link TaskObservations} time and
 * trace them as they do any task, on the {@code flow.<workflow>} topics.
 */
public final class FlowMetrics implements MeterBinder {

    /** Runs that ended or need an operator. */
    public static final String RUNS = "pgtasks.flow.runs";
    /** From a run's start to its end. */
    public static final String RUN_DURATION = "pgtasks.flow.run.duration";
    /** How long steps took. */
    public static final String STEP_DURATION = "pgtasks.flow.step.duration";
    /** Steps that failed after their last attempt. */
    public static final String STEP_FAILURES = "pgtasks.flow.step.failures";
    /** Journal events replayed per activation. */
    public static final String REPLAY_EVENTS = "pgtasks.flow.replay.events";
    /** Runs waiting. */
    public static final String WAITING = "pgtasks.flow.waiting";
    /** Runs stuck or whose compensation failed. */
    public static final String NEEDS_OPERATOR = "pgtasks.flow.needs.operator";

    private static final Logger LOGGER = LoggerFactory.getLogger(FlowMetrics.class);
    private static final Set<RunStatus> COUNTED = EnumSet.of(RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED, RunStatus.TERMINATED,
        RunStatus.STUCK, RunStatus.COMPENSATION_FAILED);
    private static final Set<RunStatus> OPERATOR = EnumSet.of(RunStatus.STUCK, RunStatus.COMPENSATION_FAILED);

    private final Flows flows;
    private final Duration refresh;
    private final InstantSource clock;
    private volatile Map<String, Map<RunStatus, Long>> latest = Map.of();
    private volatile @Nullable Instant readAt;

    /** Reads how many runs wait at most every 10 seconds. */
    public FlowMetrics(Flows flows) {
        this(flows, Duration.ofSeconds(10), InstantSource.system());
    }

    /** Reads how many runs wait at most every {@code refresh}, by this clock. */
    public FlowMetrics(Flows flows, Duration refresh, InstantSource clock) {
        this.flows = Objects.requireNonNull(flows, "flows");
        this.refresh = Objects.requireNonNull(refresh, "refresh");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        for (WorkflowRegistration<?, ?> registration : flows.workflows()) {
            String workflow = registration.ref().name();
            Gauge.builder(WAITING, this, metrics -> metrics.count(workflow, Set.of(RunStatus.WAITING)))
                .description("Runs of the workflow waiting for a time, a signal or a child")
                .tag("workflow", workflow)
                .strongReference(true)
                .register(registry);
            Gauge.builder(NEEDS_OPERATOR, this, metrics -> metrics.count(workflow, OPERATOR))
                .description("Runs of the workflow stuck or whose compensation failed: they wait for an operator")
                .tag("workflow", workflow)
                .strongReference(true)
                .register(registry);
        }
        flows.listener(new Listener(registry));
    }

    private double count(String workflow, Set<RunStatus> statuses) {
        refresh();
        Map<RunStatus, Long> counts = latest.get(workflow);
        if (counts == null) {
            return 0;
        }
        return statuses.stream().mapToLong(status -> counts.getOrDefault(status, 0L)).sum();
    }

    private synchronized void refresh() {
        Instant time = clock.instant();
        Instant last = readAt;
        if (last != null && Duration.between(last, time).compareTo(refresh) < 0) {
            return;
        }
        Map<String, Map<RunStatus, Long>> read = new HashMap<>();
        try {
            for (Flows.StatusCount count : flows.counts()) {
                read.computeIfAbsent(count.workflow(), workflow -> new HashMap<>()).put(count.status(), count.runs());
            }
        } catch (IllegalStateException notRunning) {
            LOGGER.debug("The workflows aren't running yet, so they have no counts", notRunning);
            return;
        } catch (RuntimeException e) {
            readAt = time;
            LOGGER.warn("Could not count the runs; the gauges keep the last count", e);
            return;
        }
        readAt = time;
        latest = Map.copyOf(read);
    }

    /** Counts and times what runs do on this node. */
    private static final class Listener implements FlowListener {

        private final MeterRegistry registry;

        Listener(MeterRegistry registry) {
            this.registry = registry;
        }

        @Override
        public void activated(RunView run, int replayed) {
            DistributionSummary.builder(REPLAY_EVENTS)
                .description("Journal events an activation of the workflow's runs replayed")
                .baseUnit("events")
                .tag("workflow", run.workflow())
                .register(registry)
                .record(replayed);
        }

        @Override
        public void step(RunView run, EventView step) {
            String name = Objects.requireNonNullElse(step.name(), "");
            if (step.startedAt() != null) {
                Timer.builder(STEP_DURATION)
                    .description("From a step's first attempt to its journaling")
                    .tag("workflow", run.workflow())
                    .tag("step", name)
                    .tag("outcome", step.failed() ? "failure" : "success")
                    .register(registry)
                    .record(Duration.between(step.startedAt(), step.finishedAt()));
            }
            if (step.failed()) {
                Counter.builder(STEP_FAILURES)
                    .description("Steps that failed after their last attempt")
                    .tag("workflow", run.workflow())
                    .tag("step", name)
                    .register(registry)
                    .increment();
            }
        }

        @Override
        public void settled(RunView run, RunStatus status, Instant at) {
            if (!COUNTED.contains(status)) {
                return;
            }
            String tag = status.name().toLowerCase(java.util.Locale.ROOT);
            Counter.builder(RUNS)
                .description("Runs that ended, or need an operator")
                .tag("workflow", run.workflow())
                .tag("status", tag)
                .register(registry)
                .increment();
            if (status.finished()) {
                Timer.builder(RUN_DURATION)
                    .description("From a run's start to its end")
                    .tag("workflow", run.workflow())
                    .tag("status", tag)
                    .register(registry)
                    .record(Duration.between(run.createdAt(), at));
            }
        }
    }
}
