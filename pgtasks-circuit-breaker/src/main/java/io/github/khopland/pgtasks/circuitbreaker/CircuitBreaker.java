package io.github.khopland.pgtasks.circuitbreaker;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.BatchListener;
import io.github.khopland.pgtasks.engine.extension.ClaimGate;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.spi.ExtensionEntry;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stops claiming from a topic when most of its recent tasks fail: a downstream system is probably
 * down, and claiming more only fails more. While open, one probe runs every {@link #PROBE_EVERY},
 * a claim of a single task whose failure doesn't use up an attempt, and the probe's success closes
 * it.
 *
 * <p>By default ({@link Scope#LOCAL}), each node opens and closes its own breaker independently
 * with zero store writes. With {@link #SCOPE} set to {@link Scope#CLUSTER}, opening or closing a
 * breaker is persisted in extension data and propagated across every node immediately: when any
 * node trips, all nodes stop claiming, only one node probes per {@link #PROBE_EVERY} interval
 * (coordinated via compare-and-set), and a successful probe or manual close resumes the entire
 * cluster.
 *
 * <p>It opens when {@link #OPENS_AT} of the last {@link #WINDOW} results on a node failed
 * (80 % of 50 by default), from at least {@link #MIN_TASKS} different tasks (5). A single task
 * that keeps failing doesn't open it, however often it retries, so a poison task still reaches
 * the dead letters while the rest of the topic runs. Failures that are the task's own fault don't
 * count: those the retry policy dead-letters at once ({@code Retry.deadLetterAt}), such as bad
 * input, an undecodable payload, and a task out of attempts.
 *
 * <p>Register one instance with {@code TaskEngine.builder().extension(new CircuitBreaker())} or,
 * with Spring, as an {@link Extension} bean. It then guards every topic of the engine;
 * {@link #ENABLED} turns it off for a topic, or, in the defaults, for all of them. An instance
 * installed in several engines keeps the breakers of each apart. The starter's endpoint and
 * dashboard show the open breakers, under {@code breaker}, and close one on an operator's word; the
 * health shows each open topic as held back by {@code CircuitBreaker}.
 */
public final class CircuitBreaker implements Extension {

    /** Whether a topic's breaker is per-node or coordinated across the cluster. */
    public enum Scope {
        /** Per-node (default): each node opens, probes, and closes independently with no store writes. */
        LOCAL,
        /** Cluster-wide: open/close state and probe slots are shared across all nodes via extension data. */
        CLUSTER
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(CircuitBreaker.class);
    private static final String OPEN_PREFIX = "open/";

    /** Whether the breaker guards the topic: true by default. Overrides take true/false or on/off. */
    public static final SettingKey<Boolean> ENABLED =
        SettingKey.of("breaker.enabled", Boolean.class, true, CircuitBreaker::onOff);

    /** Whether the breaker is {@link Scope#LOCAL} (default) or {@link Scope#CLUSTER}. */
    public static final SettingKey<Scope> SCOPE =
        SettingKey.of("breaker.scope", Scope.class, Scope.LOCAL, CircuitBreaker::parseScope);

    /** The share of the last {@link #WINDOW} results that must be failures: above 0, at most 1; 0.8 by default. */
    public static final SettingKey<Double> OPENS_AT =
        SettingKey.of("breaker.opens-at", Double.class, 0.8, Double::valueOf).checking(share -> {
            if (!(share > 0 && share <= 1)) {
                throw new IllegalArgumentException("must be above 0 and at most 1, not " + share);
            }
        });

    /** How many recent results on this node count: 50 by default. */
    public static final SettingKey<Integer> WINDOW =
        SettingKey.of("breaker.window", Integer.class, 50, Integer::valueOf).checking(CircuitBreaker::positive);

    /** How many different tasks must have failed among them: 5 by default. */
    public static final SettingKey<Integer> MIN_TASKS =
        SettingKey.of("breaker.min-tasks", Integer.class, 5, Integer::valueOf).checking(CircuitBreaker::positive);

    /** How long to wait between probes while open, by the store's clock: 30 s by default. Overrides take {@code 30s} or ISO-8601. */
    public static final SettingKey<Duration> PROBE_EVERY =
        SettingKey.duration("breaker.probe-every", Duration.ofSeconds(30)).checking(every -> {
            if (!every.isPositive()) {
                throw new IllegalArgumentException("must be positive, not " + every);
            }
        });

    /** The breakers of each running engine this is installed in: one instance may outlive many engines, as in tests. */
    private final List<Breakers> installed = new CopyOnWriteArrayList<>();

    /** Creates the extension; one instance serves every topic of the engines it is installed in. */
    public CircuitBreaker() {
    }

    @Override
    public String name() {
        return "CircuitBreaker";
    }

    @Override
    public List<SettingKey<?>> settings() {
        return List.of(ENABLED, SCOPE, OPENS_AT, WINDOW, MIN_TASKS, PROBE_EVERY);
    }

    @Override
    public void install(ExtensionContext context) {
        Breakers breakers = new Breakers(context);
        context.claimGate(breakers);
        context.batchListener(breakers::record);
        context.onDataChange(breakers::onDataChange);
        context.onStart(() -> {
            installed.add(breakers);
            breakers.loadClusterState();
        });
        context.onStop(() -> {
            installed.remove(breakers);
            // A restarted engine starts with every local breaker closed; cluster breakers reload on start.
            breakers.clear();
        });
        context.operatorView(breakers.view());
    }

    /** Whether the topic's breaker is open on this node, in any engine this is installed in. */
    public boolean isOpen(TopicRef<?> topic) {
        return installed.stream().anyMatch(breakers -> breakers.isOpen(topic.name()));
    }

    /** The topics whose breaker is open on this node, by name, in name order. */
    public List<String> openTopics() {
        return installed.stream().flatMap(Breakers::openTopics).distinct().sorted().toList();
    }

    /**
     * Closes the topic's breaker (on this node for {@link Scope#LOCAL}, or across the cluster for
     * {@link Scope#CLUSTER}), as if a probe had succeeded: it claims as usual at once.
     *
     * @return false if it wasn't open
     */
    public boolean close(TopicRef<?> topic) {
        boolean closed = false;
        for (Breakers breakers : installed) {
            closed |= breakers.close(topic.name());
        }
        return closed;
    }

    /** One topic's configured breaker plus its scope. */
    private record Entry(TopicBreaker breaker, Scope scope) {
    }

    /** Shared open state stored in extension data for a cluster-scoped topic. */
    private record SharedOpen(Instant openedAt, Instant nextProbe, int failures, int window) {
        String encode() {
            return openedAt.toEpochMilli() + "," + nextProbe.toEpochMilli() + "," + failures + "," + window;
        }

        static @Nullable SharedOpen decode(String value) {
            String[] parts = value.split(",", -1);
            if (parts.length != 4) {
                return null;
            }
            try {
                return new SharedOpen(
                    Instant.ofEpochMilli(Long.parseLong(parts[0])),
                    Instant.ofEpochMilli(Long.parseLong(parts[1])),
                    Integer.parseInt(parts[2]),
                    Integer.parseInt(parts[3]));
            } catch (NumberFormatException e) {
                return null;
            }
        }
    }

    /** The breakers of one engine: a claim gate, told each batch's results. */
    private static final class Breakers implements ClaimGate {

        /** A topic the breaker doesn't guard. */
        private static final Optional<Entry> OFF = Optional.empty();

        private final ExtensionContext context;
        private final ExtensionData data;
        private final Map<String, Optional<Entry>> topics = new ConcurrentHashMap<>();
        /** Cluster open entries seen before a topic's breaker was initialized lazily. */
        private final Map<String, SharedOpen> pendingShared = new ConcurrentHashMap<>();

        Breakers(ExtensionContext context) {
            this.context = context;
            this.data = context.data();
        }

        @Override
        public Permit permit(TopicRef<?> topic, int wanted) {
            Optional<Entry> found = entry(topic);
            if (found.isEmpty()) {
                return Permit.ANY;
            }
            Entry entry = found.get();
            if (entry.scope() == Scope.LOCAL) {
                return entry.breaker().permit();
            }
            return clusterPermit(topic.name(), entry.breaker());
        }

        private Permit clusterPermit(String topic, TopicBreaker breaker) {
            Permit local = breaker.checkClusterWait();
            if (local != null) {
                return local;
            }
            // Probe interval has elapsed: coordinate via CAS in ExtensionData so only one node probes.
            String key = OPEN_PREFIX + topic;
            Instant now = context.clock().instant();
            try {
                return context.transact("Coordinating circuit breaker probe for " + topic, tx -> {
                    Optional<ExtensionEntry> stored = data.get(tx, key);
                    if (stored.isEmpty()) {
                        breaker.close();
                        return Permit.ANY;
                    }
                    SharedOpen shared = SharedOpen.decode(stored.get().value());
                    if (shared == null) {
                        return breaker.permit();
                    }
                    if (now.isBefore(shared.nextProbe())) {
                        breaker.setNextProbe(shared.nextProbe());
                        return Permit.waitFor(Duration.between(now, shared.nextProbe()), "breaker open");
                    }
                    Instant nextProbe = now.plus(breaker.probeEvery());
                    SharedOpen advanced = new SharedOpen(shared.openedAt(), nextProbe, shared.failures(), shared.window());
                    if (data.putIf(tx, key, stored.get().version(), advanced.encode()).isPresent()) {
                        return breaker.grantClusterProbe(nextProbe);
                    }
                    // Another node won the probe slot right now; wait for the next interval.
                    breaker.setNextProbe(nextProbe);
                    return Permit.waitFor(breaker.probeEvery(), "breaker open");
                });
            } catch (RuntimeException e) {
                LOGGER.warn("Could not coordinate cluster breaker probe for {}; falling back to local probe timing", topic, e);
                return breaker.permit();
            }
        }

        @Override
        public void claimed(TopicRef<?> topic, List<Long> taskIds) {
            Optional<Entry> found = entry(topic);
            if (found.isEmpty()) {
                return;
            }
            Entry entry = found.get();
            entry.breaker().claimed(taskIds);
            if (entry.scope() == Scope.CLUSTER && taskIds.isEmpty() && entry.breaker().isOpen()) {
                // Nothing was available to probe; release the probe slot so the next wake can probe at once.
                updateClusterNextProbe(topic.name(), context.clock().instant(), true);
            }
        }

        void record(TopicRef<?> topic, List<BatchListener.Completed> tasks) {
            Optional<Entry> found = entry(topic);
            if (found.isEmpty()) {
                return;
            }
            Entry entry = found.get();
            TopicBreaker breaker = entry.breaker();
            boolean wasOpen = breaker.isOpen();
            TopicBreaker.Change change = breaker.record(tasks);
            switch (change) {
                case OPENED -> {
                    if (entry.scope() == Scope.CLUSTER) {
                        TopicBreaker.Open open = breaker.open();
                        if (open != null) {
                            persistOpen(topic.name(), new SharedOpen(open.openedAt(), open.nextProbe(), open.failures(), open.window()));
                        }
                        LOGGER.warn("Most recent tasks in {} fail; the cluster stops claiming from it and probes with one task every {}. "
                            + "Its breaker {}.", topic.name(), breaker.probeEvery(), breaker.describe());
                    } else {
                        LOGGER.warn("Most recent tasks in {} fail; this node stops claiming from it and probes with one task every {}. "
                            + "Its breaker {}.", topic.name(), breaker.probeEvery(), breaker.describe());
                    }
                }
                case CLOSED -> {
                    if (entry.scope() == Scope.CLUSTER) {
                        deleteSharedOpen(topic.name());
                        LOGGER.info("A probe in {} succeeded; the cluster claims from it as usual again", topic.name());
                    } else {
                        LOGGER.info("A probe in {} succeeded; this node claims from it as usual again", topic.name());
                    }
                    context.wake(topic);
                }
                case NONE -> {
                    if (wasOpen && entry.scope() == Scope.CLUSTER) {
                        TopicBreaker.Open open = breaker.open();
                        if (open != null) {
                            updateClusterNextProbe(topic.name(), open.nextProbe(), false);
                        }
                    }
                }
            }
        }

        private void persistOpen(String topic, SharedOpen shared) {
            String key = OPEN_PREFIX + topic;
            try {
                context.transact("Opening cluster circuit breaker for " + topic, tx -> {
                    data.put(tx, key, shared.encode());
                    return null;
                });
            } catch (RuntimeException e) {
                LOGGER.warn("Could not persist cluster circuit breaker open state for {}", topic, e);
            }
        }

        private void deleteSharedOpen(String topic) {
            String key = OPEN_PREFIX + topic;
            try {
                context.transact("Closing cluster circuit breaker for " + topic, tx -> {
                    data.delete(tx, key);
                    return null;
                });
            } catch (RuntimeException e) {
                LOGGER.warn("Could not clear cluster circuit breaker state for {}", topic, e);
            }
        }

        private void updateClusterNextProbe(String topic, Instant targetNextProbe, boolean allowEarlier) {
            String key = OPEN_PREFIX + topic;
            try {
                context.transact("Updating cluster circuit breaker probe time for " + topic, tx -> {
                    Optional<ExtensionEntry> stored = data.get(tx, key);
                    if (stored.isEmpty()) {
                        return null;
                    }
                    SharedOpen shared = SharedOpen.decode(stored.get().value());
                    if (shared == null) {
                        return null;
                    }
                    if (!allowEarlier && !targetNextProbe.isAfter(shared.nextProbe())) {
                        return null;
                    }
                    SharedOpen updated = new SharedOpen(shared.openedAt(), targetNextProbe, shared.failures(), shared.window());
                    data.putIf(tx, key, stored.get().version(), updated.encode());
                    return null;
                });
            } catch (RuntimeException e) {
                LOGGER.warn("Could not update cluster circuit breaker probe time for {}", topic, e);
            }
        }

        void loadClusterState() {
            try {
                List<ExtensionEntry> entries = context.transact("Loading cluster circuit breakers", tx -> data.list(tx, OPEN_PREFIX));
                for (ExtensionEntry stored : entries) {
                    String topic = stored.key().substring(OPEN_PREFIX.length());
                    SharedOpen shared = SharedOpen.decode(stored.value());
                    if (shared != null) {
                        applySharedState(topic, shared);
                    }
                }
            } catch (RuntimeException e) {
                LOGGER.warn("Could not load cluster circuit breakers on startup", e);
            }
        }

        void onDataChange(Set<String> keys) {
            if (keys.isEmpty()) {
                reloadAllClusterState();
                return;
            }
            List<String> changedTopics = keys.stream()
                .filter(key -> key.startsWith(OPEN_PREFIX))
                .map(key -> key.substring(OPEN_PREFIX.length()))
                .toList();
            if (changedTopics.isEmpty()) {
                return;
            }
            try {
                Map<String, @Nullable SharedOpen> reloaded = context.transact("Reloading cluster circuit breakers", tx -> {
                    Map<String, @Nullable SharedOpen> map = new LinkedHashMap<>();
                    for (String topic : changedTopics) {
                        Optional<ExtensionEntry> stored = data.get(tx, OPEN_PREFIX + topic);
                        map.put(topic, stored.map(entry -> SharedOpen.decode(entry.value())).orElse(null));
                    }
                    return map;
                });
                reloaded.forEach(this::applySharedState);
            } catch (RuntimeException e) {
                LOGGER.warn("Could not reload cluster circuit breakers after data change", e);
            }
        }

        private void reloadAllClusterState() {
            try {
                List<ExtensionEntry> entries = context.transact("Reloading all cluster circuit breakers", tx -> data.list(tx, OPEN_PREFIX));
                Map<String, SharedOpen> current = new LinkedHashMap<>();
                for (ExtensionEntry stored : entries) {
                    String topic = stored.key().substring(OPEN_PREFIX.length());
                    SharedOpen shared = SharedOpen.decode(stored.value());
                    if (shared != null) {
                        current.put(topic, shared);
                    }
                }
                for (String existing : List.copyOf(topics.keySet())) {
                    if (!current.containsKey(existing)) {
                        applySharedState(existing, null);
                    }
                }
                for (String pending : List.copyOf(pendingShared.keySet())) {
                    if (!current.containsKey(pending)) {
                        pendingShared.remove(pending);
                    }
                }
                current.forEach(this::applySharedState);
            } catch (RuntimeException e) {
                LOGGER.warn("Could not reload cluster circuit breakers", e);
            }
        }

        private void applySharedState(String topic, @Nullable SharedOpen shared) {
            Optional<Entry> existing = topics.get(topic);
            if (existing == null) {
                if (shared == null) {
                    pendingShared.remove(topic);
                } else {
                    pendingShared.put(topic, shared);
                }
                return;
            }
            if (existing.isEmpty() || existing.get().scope() != Scope.CLUSTER) {
                return;
            }
            TopicBreaker breaker = existing.get().breaker();
            if (shared == null) {
                if (breaker.close()) {
                    LOGGER.info("Cluster circuit breaker of {} closed; this node claims from it as usual again", topic);
                    context.wake(topic);
                }
            } else {
                boolean wasOpen = breaker.isOpen();
                breaker.openRemotely(shared.openedAt(), shared.nextProbe(), shared.failures(), shared.window());
                if (!wasOpen) {
                    LOGGER.warn("Cluster circuit breaker of {} opened on another node; this node stops claiming until a probe succeeds", topic);
                }
            }
        }

        boolean isOpen(String topic) {
            Optional<Entry> found = topics.get(topic);
            if (found != null) {
                return found.isPresent() && found.get().breaker().isOpen();
            }
            return pendingShared.containsKey(topic);
        }

        Stream<String> openTopics() {
            Stream<String> known = topics.entrySet().stream()
                .filter(entry -> entry.getValue().isPresent() && entry.getValue().get().breaker().isOpen())
                .map(Map.Entry::getKey);
            return Stream.concat(known, pendingShared.keySet().stream()).distinct();
        }

        boolean close(String topic) {
            Optional<Entry> found = topics.get(topic);
            boolean closed = false;
            boolean cluster = false;
            if (found != null && found.isPresent()) {
                cluster = found.get().scope() == Scope.CLUSTER;
                closed = found.get().breaker().close();
            }
            if (pendingShared.remove(topic) != null) {
                cluster = true;
                closed = true;
            }
            if (cluster) {
                deleteSharedOpen(topic);
            }
            if (!closed) {
                return false;
            }
            LOGGER.info("The breaker of {} was closed by hand; {} claims from it as usual again",
                topic, cluster ? "the cluster" : "this node");
            context.wake(topic);
            return true;
        }

        void clear() {
            topics.clear();
            pendingShared.clear();
        }

        /** The topic's breaker, made from its settings the first time it is needed; empty when off. */
        private Optional<Entry> entry(TopicRef<?> topic) {
            Optional<Entry> found = topics.get(topic.name());
            return found != null ? found : topics.computeIfAbsent(topic.name(), name -> create(topic));
        }

        private Optional<Entry> create(TopicRef<?> topic) {
            if (!context.topicSetting(topic, ENABLED).orElseThrow()) {
                pendingShared.remove(topic.name());
                return OFF;
            }
            Scope scope = context.topicSetting(topic, SCOPE).orElseThrow();
            TopicBreaker breaker = new TopicBreaker(
                context.topicSetting(topic, OPENS_AT).orElseThrow(),
                context.topicSetting(topic, WINDOW).orElseThrow(),
                context.topicSetting(topic, MIN_TASKS).orElseThrow(),
                context.topicSetting(topic, PROBE_EVERY).orElseThrow(),
                context.clock());
            if (scope == Scope.CLUSTER) {
                SharedOpen shared = pendingShared.remove(topic.name());
                if (shared != null) {
                    breaker.openRemotely(shared.openedAt(), shared.nextProbe(), shared.failures(), shared.window());
                }
            } else {
                pendingShared.remove(topic.name());
            }
            return Optional.of(new Entry(breaker, scope));
        }

        /** Open breakers, with "Close" on each. */
        OperatorView view() {
            return new OperatorView() {
                @Override
                public String name() {
                    return "breaker";
                }

                @Override
                public String title() {
                    return "Open circuit breakers";
                }

                @Override
                public String note() {
                    return "Breakers that are open now: each claims one probe task per interval, and closes when a probe succeeds. "
                        + "Topics with breaker.scope=cluster share open and close state across every node.";
                }

                @Override
                public List<Column> columns() {
                    return List.of(
                        Column.of("topic", "Topic", Column.Kind.TOPIC),
                        Column.text("scope", "Scope"),
                        Column.of("opened", "Opened", Column.Kind.TIME),
                        Column.of("nextProbe", "Next probe", Column.Kind.TIME),
                        Column.text("failed", "Failed"));
                }

                @Override
                public List<Row> rows() {
                    List<Row> rows = new ArrayList<>();
                    Map<String, Row> byTopic = new TreeMap<>();
                    topics.forEach((topic, found) -> {
                        if (found.isPresent()) {
                            TopicBreaker.Open open = found.get().breaker().open();
                            if (open != null) {
                                byTopic.put(topic, row(topic, found.get().scope(), open.openedAt(), open.nextProbe(), open.failures(), open.window()));
                            }
                        }
                    });
                    pendingShared.forEach((topic, shared) -> byTopic.putIfAbsent(topic,
                        row(topic, Scope.CLUSTER, shared.openedAt(), shared.nextProbe(), shared.failures(), shared.window())));
                    rows.addAll(byTopic.values());
                    return rows;
                }

                private Row row(String topic, Scope scope, Instant openedAt, Instant nextProbe, int failures, int window) {
                    Map<String, Object> values = new LinkedHashMap<>();
                    values.put("topic", topic);
                    values.put("scope", scope.name().toLowerCase(Locale.ROOT));
                    values.put("opened", openedAt);
                    values.put("nextProbe", nextProbe);
                    values.put("failed", failures + " of the last " + window);
                    return new Row(topic, values, Set.of("close"));
                }

                @Override
                public @Nullable TopicState topic(String topic) {
                    return isOpen(topic) ? TopicState.of("breaker open", "close") : null;
                }

                @Override
                public List<Action> actions() {
                    return List.of(Action.of("close", "Close breaker",
                        "Claims from the topic as usual again, as if a probe had succeeded.", topic -> close(topic)));
                }
            };
        }
    }

    private static boolean onOff(String text) {
        return switch (text.trim().toLowerCase(Locale.ROOT)) {
            case "true", "on" -> true;
            case "false", "off" -> false;
            default -> throw new IllegalArgumentException("breaker.enabled takes true, false, on or off, not " + text);
        };
    }

    private static Scope parseScope(String text) {
        return switch (text.trim().toLowerCase(Locale.ROOT)) {
            case "local" -> Scope.LOCAL;
            case "cluster" -> Scope.CLUSTER;
            default -> throw new IllegalArgumentException("breaker.scope takes local or cluster, not " + text);
        };
    }

    private static void positive(int value) {
        if (value < 1) {
            throw new IllegalArgumentException("must be at least 1, not " + value);
        }
    }

    @Override
    public String toString() {
        return "CircuitBreaker" + openTopics();
    }
}
