package io.github.khopland.pgtasks.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.PartitionStatus;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Gauges per partition of the feeds a node declares, tagged {@code feed} and {@code partition},
 * from {@link Feeds#status()}, read at most once per {@code refresh}. Gauges for partitions
 * added at runtime appear with the first read that sees them; until the engine runs, there are
 * none. Every node that declares a feed shows the same values, read from the store.
 *
 * <ul>
 *   <li>{@value #PARTITIONS}: how many partitions the feeds have. It is there from the start, so
 *       every scrape reads the status and finds new partitions.</li>
 *   <li>{@value #LAG}: entries after the cursor, for a source that is
 *       {@link io.github.khopland.pgtasks.feed.source.Lag}, such as Kafka. Alert when it keeps
 *       growing: the feed reads slower than it is written.</li>
 *   <li>{@value #CURSOR_AGE}: seconds since the cursor last moved; NaN until it has. It grows
 *       while nothing new comes, so alert on it only for a feed that is always written to, or
 *       together with the lag.</li>
 *   <li>{@value #FAILURES}: reads that failed in a row, and {@value #FAILING}: seconds since they
 *       began to, 0 while reads work. A feed is retried forever and never dead-lettered, so
 *       alert on this: a source that can't be read for minutes needs someone.</li>
 *   <li>{@value #PAUSED}: 1 while the partition or its whole feed is paused.</li>
 * </ul>
 */
public final class FeedMetrics implements MeterBinder {

    /** Partitions of the feeds. */
    public static final String PARTITIONS = "pgtasks.feed.partitions";
    /** Entries after the cursor. */
    public static final String LAG = "pgtasks.feed.lag";
    /** Seconds since the cursor moved. */
    public static final String CURSOR_AGE = "pgtasks.feed.cursor.age";
    /** Reads that failed in a row. */
    public static final String FAILURES = "pgtasks.feed.failures";
    /** Seconds since reads began to fail. */
    public static final String FAILING = "pgtasks.feed.failing";
    /** 1 if paused. */
    public static final String PAUSED = "pgtasks.feed.paused";

    private static final Logger LOGGER = LoggerFactory.getLogger(FeedMetrics.class);

    private final Feeds feeds;
    private final Duration refresh;
    private final InstantSource clock;
    private final Set<String> registered = ConcurrentHashMap.newKeySet();
    private final Set<String> lagged = ConcurrentHashMap.newKeySet();
    private volatile Map<String, PartitionStatus> latest = Map.of();
    private volatile @Nullable Instant readAt;
    private volatile @Nullable MeterRegistry registry;

    /** Reads the feeds' status at most every 10 seconds. */
    public FeedMetrics(Feeds feeds) {
        this(feeds, Duration.ofSeconds(10), InstantSource.system());
    }

    /** Reads the feeds' status at most every {@code refresh}, by this clock. */
    public FeedMetrics(Feeds feeds, Duration refresh, InstantSource clock) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.refresh = Objects.requireNonNull(refresh, "refresh");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        this.registry = registry;
        Gauge.builder(PARTITIONS, this, metrics -> {
                metrics.refresh(false);
                return metrics.latest.size();
            })
            .description("Partitions of the feeds this node declares")
            .strongReference(true)
            .register(registry);
        refresh(true);
    }

    /** Reads the status again unless it was read within the refresh, and registers gauges for partitions new to it. */
    private synchronized void refresh(boolean now) {
        Instant time = clock.instant();
        Instant last = readAt;
        if (!now && last != null && Duration.between(last, time).compareTo(refresh) < 0) {
            return;
        }
        List<PartitionStatus> read;
        try {
            read = feeds.status();
        } catch (IllegalStateException notRunning) {
            // Not installed in a running engine yet: nothing to show, and read again at the next scrape.
            LOGGER.debug("The feeds aren't running yet, so they have no gauges", notRunning);
            return;
        } catch (RuntimeException e) {
            readAt = time;
            LOGGER.warn("Could not read the feeds' status; the gauges keep the last one", e);
            return;
        }
        readAt = time;
        Map<String, PartitionStatus> byKey = new HashMap<>();
        read.forEach(status -> byKey.put(key(status), status));
        latest = Map.copyOf(byKey);
        MeterRegistry bound = registry;
        if (bound == null) {
            return;
        }
        for (PartitionStatus status : read) {
            String key = key(status);
            if (registered.add(key)) {
                register(bound, status.feed(), status.partition(), key);
            }
            if (status.lag() != null && lagged.add(key)) {
                gauge(bound, LAG, "Entries after the feed partition's cursor", "entries", status, key, PartitionStatus::lag);
            }
        }
    }

    private void register(MeterRegistry registry, String feed, String partition, String key) {
        Gauge.builder(CURSOR_AGE, this, metrics -> metrics.age(key, PartitionStatus::cursorUpdatedAt, Double.NaN))
            .description("Seconds since the feed partition's cursor moved; NaN until it has")
            .baseUnit("seconds")
            .tag("feed", feed)
            .tag("partition", partition)
            .strongReference(true)
            .register(registry);
        Gauge.builder(FAILING, this, metrics -> metrics.age(key, PartitionStatus::failingSince, 0))
            .description("Seconds since reads of the feed partition began to fail; 0 while they work")
            .baseUnit("seconds")
            .tag("feed", feed)
            .tag("partition", partition)
            .strongReference(true)
            .register(registry);
        PartitionStatus any = Objects.requireNonNull(latest.get(key));
        gauge(registry, FAILURES, "Reads of the feed partition that failed in a row", null, any, key, PartitionStatus::failures);
        gauge(registry, PAUSED, "1 while the feed partition, or its whole feed, is paused", null, any, key,
            status -> status.paused() ? 1 : 0);
    }

    private void gauge(MeterRegistry registry, String name, String description, @Nullable String unit, PartitionStatus status, String key,
                       Function<PartitionStatus, @Nullable Number> value) {
        Gauge.Builder<FeedMetrics> builder = Gauge.builder(name, this, metrics -> metrics.value(key, value))
            .description(description)
            .tag("feed", status.feed())
            .tag("partition", status.partition())
            .strongReference(true);
        if (unit != null) {
            builder.baseUnit(unit);
        }
        builder.register(registry);
    }

    private @Nullable PartitionStatus status(String key) {
        refresh(false);
        return latest.get(key);
    }

    private double value(String key, Function<PartitionStatus, @Nullable Number> value) {
        PartitionStatus status = status(key);
        Number number = status == null ? null : value.apply(status);
        return number == null ? Double.NaN : number.doubleValue();
    }

    private double age(String key, Function<PartitionStatus, @Nullable Instant> since, double never) {
        PartitionStatus status = status(key);
        if (status == null) {
            return Double.NaN;
        }
        Instant from = since.apply(status);
        return from == null ? never : Math.max(0, Duration.between(from, clock.instant()).toMillis() / 1000.0);
    }

    private static String key(PartitionStatus status) {
        return status.feed() + "/" + status.partition();
    }
}
