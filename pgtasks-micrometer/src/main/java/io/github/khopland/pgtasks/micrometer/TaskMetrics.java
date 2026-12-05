package io.github.khopland.pgtasks.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToDoubleFunction;

import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.TopicSnapshot;
import io.github.khopland.pgtasks.engine.EngineHealth;
import io.github.khopland.pgtasks.engine.TaskEngine;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Queue gauges per topic, from the counts the housekeeping leader snapshots (every minute by
 * default), so a scrape never counts the queue. Snapshots are read at most once per
 * {@code refresh}, and gauges for topics created at runtime appear with the first read that
 * sees them. Bound to an engine, it reads nothing until the engine has prepared the store (the
 * schema may not exist before), so the gauges are empty until then.
 *
 * <ul>
 *   <li>{@value #TOPICS}: how many topics the last snapshot has. It is there from the start, so
 *       every scrape reads the snapshots and finds new topics, also when the application starts
 *       before the first snapshot is taken.</li>
 *   <li>{@value #QUEUE}, by topic and state: scheduled, retrying, ready, active, suspended,
 *       dead_letter, and due (delayed or retrying tasks whose time has come).</li>
 *   <li>{@value #OLDEST_READY}: seconds since the oldest ready task was pushed, 0 if none is
 *       ready. The most useful thing to alert on: it grows when a topic stops keeping up, however
 *       fast it was going before.</li>
 *   <li>{@value #FAILING}: unfinished tasks whose last run failed, dead letters included, and
 *       {@value #OLDEST_FAILING}: seconds since the longest-failing of them first failed, 0 if
 *       none is. Alert on this one rather than on dead letters, which may take days to come.</li>
 *   <li>{@value #SNAPSHOT_AGE}: seconds since the counts were taken. If it grows past a few
 *       snapshot intervals, no node is running housekeeping.</li>
 *   <li>{@value #HELD}: seconds an extension's claim gate has held the topic back on this node
 *       without a break, such as an open circuit breaker or a rate limit; 0 while it
 *       claims. Read from this node's memory, not the snapshot, when bound to an engine.</li>
 * </ul>
 */
public final class TaskMetrics implements MeterBinder {
    // Every gauge holds this binder strongly: Micrometer's default weak reference let an
    // instance bound by hand, without a reference kept, be collected, and its gauges read NaN.

    /** Topics in the last snapshot. */
    public static final String TOPICS = "pgtasks.queue.topics";
    /** Unfinished tasks per topic and state. */
    public static final String QUEUE = "pgtasks.queue";
    /** Seconds since the oldest ready task of a topic was pushed. */
    public static final String OLDEST_READY = "pgtasks.queue.oldest.ready";
    /** Unfinished tasks of a topic whose last run failed. */
    public static final String FAILING = "pgtasks.queue.failing";
    /** Seconds since the longest-failing task of a topic first failed. */
    public static final String OLDEST_FAILING = "pgtasks.queue.oldest.failing";
    /** Seconds since a topic's counts were taken. */
    public static final String SNAPSHOT_AGE = "pgtasks.queue.snapshot.age";
    /** Seconds a claim gate has held a topic back on this node. */
    public static final String HELD = "pgtasks.claims.held";
    /** Housekeeping and extension jobs whose last run on this node failed. */
    public static final String FAILING_JOBS = "pgtasks.jobs.failing";

    private static final Logger LOGGER = LoggerFactory.getLogger(TaskMetrics.class);
    private static final Map<String, ToDoubleFunction<QueueCounts>> STATES = Map.of(
        "scheduled", QueueCounts::scheduled,
        "retrying", QueueCounts::retrying,
        "ready", QueueCounts::ready,
        "active", QueueCounts::active,
        "suspended", QueueCounts::suspended,
        "dead_letter", QueueCounts::deadLetters,
        "due", QueueCounts::due);

    private final Callable<List<TopicSnapshot>> snapshots;
    private final BooleanSupplier readable;
    private final Duration refresh;
    private final InstantSource clock;
    /** The topics this node's claim gates hold back now; none without an engine. */
    private final Supplier<List<EngineHealth.HeldTopic>> held;
    /** Number of housekeeping or extension jobs currently failing on this node; 0 without an engine. */
    private final java.util.function.LongSupplier failingJobs;
    private final Set<String> registered = ConcurrentHashMap.newKeySet();
    private volatile Map<String, TopicSnapshot> latest = Map.of();
    private volatile @Nullable Instant readAt;
    private volatile @Nullable MeterRegistry registry;

    /** Reads the engine's snapshots at most every 10 seconds, once the engine has prepared the store. */
    public TaskMetrics(TaskEngine engine) {
        this(engine.admin()::snapshots, engine::prepared, Duration.ofSeconds(10), InstantSource.system(), engine::heldTopics,
            () -> engine.health().jobs().stream().filter(EngineHealth.JobStatus::failing).count());
    }

    /**
     * Reads snapshots from elsewhere, such as a monitoring service without an engine of its own,
     * at most every {@code refresh}. {@value #HELD} and {@value #FAILING_JOBS} are then always 0:
     * only an engine knows its gates and jobs.
     */
    public TaskMetrics(Callable<List<TopicSnapshot>> snapshots, Duration refresh, InstantSource clock) {
        this(snapshots, () -> true, refresh, clock, List::of, () -> 0L);
    }

    private TaskMetrics(Callable<List<TopicSnapshot>> snapshots, BooleanSupplier readable, Duration refresh, InstantSource clock,
                        Supplier<List<EngineHealth.HeldTopic>> held, java.util.function.LongSupplier failingJobs) {
        this.held = held;
        this.failingJobs = failingJobs;
        this.readable = readable;
        this.snapshots = Objects.requireNonNull(snapshots, "snapshots");
        this.refresh = Objects.requireNonNull(refresh, "refresh");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder(TOPICS, this, metrics -> {
                metrics.refresh(false);
                return metrics.latest.size();
            })
            .description("Topics in the last queue snapshot")
            .strongReference(true)
            .register(registry);
        Gauge.builder(FAILING_JOBS, this, metrics -> metrics.failingJobs.getAsLong())
            .description("Housekeeping and extension jobs whose last run on this node failed")
            .baseUnit("jobs")
            .strongReference(true)
            .register(registry);
        refresh(true);
    }

    private @Nullable TopicSnapshot snapshot(String topic) {
        refresh(false);
        return latest.get(topic);
    }

    private synchronized void refresh(boolean now) {
        if (!readable.getAsBoolean()) {
            // Before the engine has prepared the store, its tables may not exist yet. Not marked as
            // read, so the first scrape after it has reads at once.
            return;
        }
        Instant time = clock.instant();
        Instant last = readAt;
        if (!now && last != null && Duration.between(last, time).compareTo(refresh) < 0) {
            return;
        }
        readAt = time;
        try {
            Map<String, TopicSnapshot> read = new HashMap<>();
            snapshots.call().forEach(snapshot -> read.put(snapshot.topic(), snapshot));
            latest = Map.copyOf(read);
        } catch (Exception e) {
            LOGGER.warn("Could not read the queue snapshots; the gauges keep the last ones", e);
        }
        latest.keySet().stream().filter(registered::add).forEach(this::register);
    }

    private void register(String topic) {
        MeterRegistry registry = Objects.requireNonNull(this.registry, "bindTo(registry) first");
        STATES.forEach((state, value) -> Gauge.builder(QUEUE, this, metrics -> metrics.count(topic, value))
            .description("Unfinished tasks, from the last snapshot")
            .baseUnit("tasks")
            .tag("topic", topic)
            .tag("state", state)
            .strongReference(true)
            .register(registry));
        Gauge.builder(OLDEST_READY, this, metrics -> metrics.age(topic, snapshot -> snapshot.counts().oldestReadyAt()))
            .description("Seconds since the oldest ready task was pushed, from the last snapshot; 0 if none is ready")
            .baseUnit("seconds")
            .tag("topic", topic)
            .strongReference(true)
            .register(registry);
        Gauge.builder(FAILING, this, metrics -> metrics.count(topic, QueueCounts::failing))
            .description("Unfinished tasks whose last run failed, from the last snapshot")
            .baseUnit("tasks")
            .tag("topic", topic)
            .strongReference(true)
            .register(registry);
        Gauge.builder(OLDEST_FAILING, this, metrics -> metrics.age(topic, snapshot -> snapshot.counts().oldestFailingAt()))
            .description("Seconds since the longest-failing task first failed, from the last snapshot; 0 if none is failing")
            .baseUnit("seconds")
            .tag("topic", topic)
            .strongReference(true)
            .register(registry);
        Gauge.builder(SNAPSHOT_AGE, this, metrics -> metrics.age(topic, TopicSnapshot::takenAt))
            .description("Seconds since the queue counts were snapshotted")
            .baseUnit("seconds")
            .tag("topic", topic)
            .strongReference(true)
            .register(registry);
        Gauge.builder(HELD, this, metrics -> metrics.heldFor(topic))
            .description("Seconds an extension's claim gate has held the topic back on this node without a break; 0 while it claims")
            .baseUnit("seconds")
            .tag("topic", topic)
            .strongReference(true)
            .register(registry);
    }

    /** How long this node's claim gates have held the topic back, by the clock the engine held it by; 0 if they don't. */
    private double heldFor(String topic) {
        for (EngineHealth.HeldTopic each : held.get()) {
            if (each.topic().equals(topic)) {
                return Math.max(0, Duration.between(each.since(), clock.instant()).toMillis() / 1000.0);
            }
        }
        return 0;
    }

    private double count(String topic, ToDoubleFunction<QueueCounts> value) {
        TopicSnapshot snapshot = snapshot(topic);
        return snapshot == null ? Double.NaN : value.applyAsDouble(snapshot.counts());
    }

    private double age(String topic, Function<TopicSnapshot, @Nullable Instant> since) {
        TopicSnapshot snapshot = snapshot(topic);
        if (snapshot == null) {
            return Double.NaN;
        }
        Instant from = since.apply(snapshot);
        return from == null ? 0 : Math.max(0, Duration.between(from, clock.instant()).toMillis() / 1000.0);
    }
}
