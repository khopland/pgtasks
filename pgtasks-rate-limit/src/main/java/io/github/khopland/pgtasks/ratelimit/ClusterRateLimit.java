package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

import io.github.khopland.pgtasks.TopicRef;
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
 * A cluster-wide rate limit shared by every node on the store. A topic with a positive
 * {@link #PER_WINDOW} may claim that many tasks per {@link #WINDOW} across the cluster. By
 * default ({@link Mode#SLIDING}) it uses an approximate sliding window from the previous and
 * current fixed windows: an idle topic can spend a whole window's allowance at once, and a busy
 * one gets claims back as the previous window counts for less. Setting {@link #MODE} to
 * {@link Mode#STRICT} keeps exact rolling-window admissions instead, guaranteeing that admitted
 * claims across all nodes in any rolling window of length {@link #WINDOW} never exceed
 * {@link #PER_WINDOW}. Register one with {@code TaskEngine.builder().extension(new ClusterRateLimit())}.
 *
 * <p>The counters and runtime overrides are entries of the extension's
 * {@linkplain ExtensionContext#data data}, the same on every store: no table, migration or module
 * of its own. Each claim counts in a short transaction of its own, and nodes take turns on a
 * topic's counter. A counter that fails, such as when the database can't be reached, holds the
 * topic back instead of letting it claim without a limit.
 *
 * <p>Runtime overrides ({@link #setOverride} and {@link #clearOverride}) take effect across every
 * node as soon as they commit, overriding {@link #PER_WINDOW}, {@link #WINDOW} and {@link #MODE}
 * without restarting. Setting an override's {@code perWindow} to {@code 0} disables the limit for
 * that topic; a positive value throttles it immediately. Its {@code rate-limit} operator view shows
 * every limited or overridden topic in the starter's endpoint and dashboard, with current usage and
 * a {@code clear-override} action.
 */
public final class ClusterRateLimit implements Extension {

    /**
     * How a topic's cluster rate limit window is counted.
     */
    public enum Mode {
        /** Approximate sliding window from the previous and current fixed windows; fast and constant size. */
        SLIDING,
        /** Exact rolling window guaranteeing admitted claims in any rolling window never exceed the limit. */
        STRICT
    }

    /**
     * A live runtime rate-limit override stored in extension data for one topic.
     */
    public static final class LimitOverride {

        private final String topic;
        private final long perWindow;
        private final @Nullable Duration window;
        private final @Nullable Mode mode;
        private final long version;
        private final Instant updatedAt;

        LimitOverride(String topic, long perWindow, @Nullable Duration window, @Nullable Mode mode, long version, Instant updatedAt) {
            this.topic = Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("a topic name must not be blank");
            }
            nonNegative(perWindow);
            if (window != null) {
                ClusterRateLimit.window(window);
            }
            if (version < 1) {
                throw new IllegalArgumentException("an override version is 1 or more, not " + version);
            }
            this.perWindow = perWindow;
            this.window = window;
            this.mode = mode;
            this.version = version;
            this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
        }

        /** The topic name. */
        public String topic() {
            return topic;
        }

        /** Claims allowed per window across all nodes; {@code 0} disables the limit for this topic. */
        public long perWindow() {
            return perWindow;
        }

        /** Override window duration, or null to keep the topic's configured {@link #WINDOW}. */
        public @Nullable Duration window() {
            return window;
        }

        /** Override window mode, or null to keep the topic's configured {@link #MODE}. */
        public @Nullable Mode mode() {
            return mode;
        }

        /** The stored entry's version, positive and new on each write, for optimistic concurrency. */
        public long version() {
            return version;
        }

        /** When the override was last written, by the store's clock. */
        public Instant updatedAt() {
            return updatedAt;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof LimitOverride that
                && topic.equals(that.topic)
                && perWindow == that.perWindow
                && Objects.equals(window, that.window)
                && mode == that.mode
                && version == that.version
                && updatedAt.equals(that.updatedAt);
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, perWindow, window, mode, version, updatedAt);
        }

        @Override
        public String toString() {
            return "LimitOverride[topic=" + topic + ", perWindow=" + perWindow + ", window=" + window
                + ", mode=" + mode + ", version=" + version + ", updatedAt=" + updatedAt + "]";
        }
    }

    /** How long the window is; one minute by default, and at least a millisecond. Overrides take {@code 1m} or ISO-8601. */
    public static final SettingKey<Duration> WINDOW =
        SettingKey.duration("cluster.window", Duration.ofMinutes(1)).checking(ClusterRateLimit::window);

    /** Claims allowed per window across all nodes; zero, the default, leaves the topic unlimited. */
    public static final SettingKey<Long> PER_WINDOW =
        SettingKey.of("cluster.per-window", Long.class, 0L, Long::valueOf).checking(ClusterRateLimit::nonNegative);

    /** How the window is counted: {@link Mode#SLIDING} by default, or {@link Mode#STRICT} for an exact rolling cap. */
    public static final SettingKey<Mode> MODE =
        SettingKey.of("cluster.mode", Mode.class, Mode.SLIDING, ClusterRateLimit::parseMode);

    /** How long a topic waits after the shared counter failed, before asking it again. */
    private static final Duration FAILED_COUNTER_WAIT = Duration.ofSeconds(1);

    /** Key prefix in extension data for live runtime overrides. Topic names never contain a slash. */
    private static final String OVERRIDE_PREFIX = "override/";

    private static final Logger LOGGER = LoggerFactory.getLogger(ClusterRateLimit.class);

    /** Each topic's counter, shared by every node; see {@link SharedWindows}. */
    interface Counters {
        /** Applies {@code action} to the topic's counter in {@code mode} at the shared time {@code now} (epoch milliseconds), and keeps what it changed. */
        <R> R update(String topic, Mode mode, Update<R> action);

        /** Same as {@link #update(String, Mode, Update)}, attaching an optional expiry TTL when writing the counter. */
        default <R> R update(String topic, Mode mode, @Nullable Duration ttl, Update<R> action) {
            return update(topic, mode, action);
        }
    }

    /** A change to one topic's counter. */
    @FunctionalInterface
    interface Update<R> {
        R apply(WindowCounter counter, long now);
    }

    private final Function<ExtensionContext, Counters> counters;
    /** One per running engine this is installed in: one instance may outlive many engines, as in tests. */
    private final List<Installed> installed = new CopyOnWriteArrayList<>();

    /** Counts in the extension's data in the engine's store. */
    public ClusterRateLimit() {
        this(SharedWindows::new);
    }

    @Override
    public String name() {
        return "ClusterRateLimit";
    }

    /** With other counters, for tests. */
    ClusterRateLimit(Function<ExtensionContext, Counters> counters) {
        this.counters = Objects.requireNonNull(counters, "counters");
    }

    @Override
    public List<SettingKey<?>> settings() {
        return List.of(WINDOW, PER_WINDOW, MODE);
    }

    @Override
    public void install(ExtensionContext context) {
        Installed instance = new Installed(context, counters.apply(context));
        context.claimGate(instance);
        context.onStart(() -> {
            instance.start();
            installed.add(instance);
        });
        context.onStop(() -> {
            installed.remove(instance);
            instance.clear();
        });
        context.onDataChange(instance::onDataChange);
        context.operatorView(instance.view());
    }

    /**
     * Reads the active runtime override for {@code topic} from the store, if any.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public Optional<LimitOverride> override(String topic) {
        return installed().override(topicName(topic));
    }

    /**
     * Reads every active runtime override from the store, in topic name order.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public List<LimitOverride> overrides() {
        return installed().overrides();
    }

    /**
     * Sets a live runtime override for {@code topic}, keeping its configured {@link #WINDOW} and
     * {@link #MODE}. A {@code perWindow} of {@code 0} disables the cluster rate limit for that
     * topic; a positive value throttles claims immediately across all nodes.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public LimitOverride setOverride(String topic, long perWindow) {
        return setOverride(topic, perWindow, null, null, null);
    }

    /**
     * Sets a live runtime override for {@code topic} unconditionally. Null {@code window} or
     * {@code mode} keeps the topic's configured setting. A {@code perWindow} of {@code 0} disables
     * the cluster rate limit for that topic; a positive value throttles claims immediately across
     * all nodes.
     *
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public LimitOverride setOverride(String topic, long perWindow, @Nullable Duration window, @Nullable Mode mode) {
        return setOverride(topic, perWindow, window, mode, null);
    }

    /**
     * Sets a live runtime override for {@code topic}, optionally guarded by optimistic concurrency.
     * Null {@code window} or {@code mode} keeps the topic's configured setting. A {@code perWindow}
     * of {@code 0} disables the cluster rate limit for that topic; a positive value throttles
     * claims immediately across all nodes.
     *
     * @param expectedVersion when non-null, writes only if the override is currently at this
     *                        version ({@code 0} if no override exists yet); throws
     *                        {@link IllegalStateException} on a mismatch
     * @throws IllegalStateException on version conflict, or if this is not installed in a running engine
     */
    public LimitOverride setOverride(String topic, long perWindow, @Nullable Duration window, @Nullable Mode mode,
                                     @Nullable Long expectedVersion) {
        String name = topicName(topic);
        nonNegative(perWindow);
        if (window != null) {
            window(window);
        }
        if (expectedVersion != null && expectedVersion < 0) {
            throw new IllegalArgumentException("an expected version is 0 or more, not " + expectedVersion);
        }
        return installed().setOverride(name, perWindow, window, mode, expectedVersion);
    }

    /**
     * Removes any active runtime override for {@code topic}, reverting it to its configured
     * settings across all nodes.
     *
     * @return false if no override was active
     * @throws IllegalStateException unless this is installed in a running engine
     */
    public boolean clearOverride(String topic) {
        return clearOverride(topic, null);
    }

    /**
     * Removes the active runtime override for {@code topic}, optionally guarded by optimistic
     * concurrency, reverting it to its configured settings across all nodes.
     *
     * @param expectedVersion when non-null, removes only if the override is currently at this
     *                        version; throws {@link IllegalStateException} if an override exists at
     *                        a different version
     * @return false if no override was active
     * @throws IllegalStateException on version conflict, or if this is not installed in a running engine
     */
    public boolean clearOverride(String topic, @Nullable Long expectedVersion) {
        String name = topicName(topic);
        if (expectedVersion != null && expectedVersion < 1) {
            throw new IllegalArgumentException("an expected version to clear is at least 1, not " + expectedVersion);
        }
        return installed().clearOverride(name, expectedVersion);
    }

    private Installed installed() {
        return installed.stream().findFirst().orElseThrow(() -> new IllegalStateException("ClusterRateLimit isn't installed in a running engine"));
    }

    /** One engine's gate, local override cache, and operator view. */
    private static final class Installed implements ClaimGate {

        private final ExtensionContext context;
        private final ExtensionData data;
        private final Counters counter;
        // One map per installed gate: a topic polls on one thread per engine, so it holds at most one reservation at a time.
        private final Map<TopicRef<?>, WindowCounter.Admission> reservations = new ConcurrentHashMap<>();
        private final Map<String, LimitOverride> overrides = new ConcurrentHashMap<>();

        Installed(ExtensionContext context, Counters counter) {
            this.context = context;
            this.data = context.data();
            this.counter = counter;
        }

        void start() {
            reloadAllOverrides(false);
        }

        void clear() {
            overrides.clear();
            reservations.clear();
        }

        @Override
        public Permit permit(TopicRef<?> topic, int wanted) {
            Effective effective = effective(topic, overrides.get(topic.name()));
            // A reservation left from a permit the engine never settled is handed back first.
            WindowCounter.Admission stale = reservations.remove(topic);
            if (effective.perWindow() <= 0) {
                if (stale != null) {
                    try {
                        counter.update(topic.name(), stale.mode(), counterTtl(stale.windowMillis()), (state, now) -> {
                            state.settle(stale, 0, now);
                            return true;
                        });
                    } catch (RuntimeException e) {
                        LOGGER.warn("Could not return stale rate limit reservation for {}", topic, e);
                    }
                }
                return Permit.ANY;
            }
            long windowMillis = effective.window().toMillis();
            WindowCounter.Admission admitted;
            try {
                admitted = counter.update(topic.name(), effective.mode(), counterTtl(windowMillis), (state, now) -> {
                    if (stale != null) {
                        state.settle(stale, 0, now);
                    }
                    return state.admit(now, windowMillis, effective.perWindow(), Math.max(1, wanted));
                });
            } catch (RuntimeException e) {
                // The engine claims without a gate that throws; a limit that can't be counted
                // holds the topic back instead. A stale reservation fades with its window.
                LOGGER.warn("The shared rate limit counter failed for {}; holding claims back", topic, e);
                return Permit.waitFor(FAILED_COUNTER_WAIT, "rate limit counter failed");
            }
            if (admitted.waits()) {
                return Permit.waitFor(admitted.delay());
            }
            reservations.put(topic, admitted);
            return Permit.atMost((int) admitted.reserved());
        }

        @Override
        public void claimed(TopicRef<?> topic, List<Long> taskIds) {
            WindowCounter.Admission admitted = reservations.remove(topic);
            int tasks = taskIds.size();
            if (admitted != null && tasks < admitted.reserved()) {
                // Only a claim that got fewer than it reserved has anything to give back.
                counter.update(topic.name(), admitted.mode(), counterTtl(admitted.windowMillis()), (state, now) -> {
                    state.settle(admitted, tasks, now);
                    return true;
                });
            }
        }

        private static Duration counterTtl(long windowMillis) {
            Duration window = Duration.ofMillis(Math.max(1L, windowMillis));
            Duration twoWindows = window.compareTo(Duration.ofDays(180)) >= 0 ? Duration.ofDays(365) : window.multipliedBy(2);
            return twoWindows.compareTo(Duration.ofMinutes(1)) < 0 ? Duration.ofMinutes(1) : twoWindows;
        }

        Optional<LimitOverride> override(String topic) {
            return context.transact("Reading the rate limit override for " + topic,
                transaction -> data.get(transaction, OVERRIDE_PREFIX + topic).map(entry -> decodeOverride(topic, entry)));
        }

        List<LimitOverride> overrides() {
            return List.copyOf(readOverrides("Reading the rate limit overrides").values());
        }

        private Map<String, LimitOverride> readOverrides(String what) {
            return context.transact(what, transaction -> {
                Map<String, LimitOverride> map = new LinkedHashMap<>();
                for (ExtensionEntry entry : data.list(transaction, OVERRIDE_PREFIX)) {
                    String topic = entry.key().substring(OVERRIDE_PREFIX.length());
                    map.put(topic, decodeOverride(topic, entry));
                }
                return map;
            });
        }

        LimitOverride setOverride(String topic, long perWindow, @Nullable Duration window, @Nullable Mode mode, @Nullable Long expectedVersion) {
            String key = OVERRIDE_PREFIX + topic;
            String encoded = encodeOverride(perWindow, window, mode);
            ExtensionEntry written = context.transact("Setting the rate limit override for " + topic, transaction -> {
                if (expectedVersion == null) {
                    return data.put(transaction, key, encoded);
                }
                return data.putIf(transaction, key, expectedVersion, encoded)
                    .orElseThrow(() -> new IllegalStateException("Rate limit override for " + topic + " is not at version " + expectedVersion));
            });
            LimitOverride result = decodeOverride(topic, written);
            overrides.put(topic, result);
            context.wake(topic);
            return result;
        }

        boolean clearOverride(String topic, @Nullable Long expectedVersion) {
            String key = OVERRIDE_PREFIX + topic;
            boolean deleted = context.transact("Clearing the rate limit override for " + topic, transaction -> {
                if (expectedVersion == null) {
                    return data.delete(transaction, key);
                }
                if (data.deleteIf(transaction, key, expectedVersion)) {
                    return true;
                }
                Optional<ExtensionEntry> current = data.get(transaction, key);
                if (current.isPresent()) {
                    throw new IllegalStateException("Rate limit override for " + topic + " is at version " + current.get().version()
                        + ", not " + expectedVersion);
                }
                return false;
            });
            if (deleted) {
                overrides.remove(topic);
                context.wake(topic);
            }
            return deleted;
        }

        void onDataChange(Set<String> keys) {
            if (keys.isEmpty()) {
                reloadAllOverrides(true);
                return;
            }
            List<String> topics = keys.stream()
                .filter(key -> key.startsWith(OVERRIDE_PREFIX))
                .map(key -> key.substring(OVERRIDE_PREFIX.length()))
                .toList();
            if (topics.isEmpty()) {
                // Counter updates carry the bare topic name; ignore them without querying the store.
                return;
            }
            Map<String, @Nullable LimitOverride> reloaded = context.transact("Reloading rate limit overrides", transaction -> {
                Map<String, @Nullable LimitOverride> map = new LinkedHashMap<>();
                for (String topic : topics) {
                    Optional<ExtensionEntry> entry = data.get(transaction, OVERRIDE_PREFIX + topic);
                    map.put(topic, entry.map(stored -> decodeOverride(topic, stored)).orElse(null));
                }
                return map;
            });
            List<String> changed = new ArrayList<>();
            reloaded.forEach((topic, current) -> {
                LimitOverride previous = overrides.get(topic);
                if (!Objects.equals(previous, current)) {
                    if (current == null) {
                        overrides.remove(topic);
                    } else {
                        overrides.put(topic, current);
                    }
                    changed.add(topic);
                }
            });
            changed.forEach(context::wake);
        }

        private void reloadAllOverrides(boolean wakeChanged) {
            Map<String, LimitOverride> loaded = readOverrides("Loading rate limit overrides");
            List<String> changed = new ArrayList<>();
            for (String existing : List.copyOf(overrides.keySet())) {
                if (!loaded.containsKey(existing)) {
                    overrides.remove(existing);
                    changed.add(existing);
                }
            }
            loaded.forEach((topic, current) -> {
                LimitOverride previous = overrides.put(topic, current);
                if (!Objects.equals(previous, current)) {
                    changed.add(topic);
                }
            });
            if (wakeChanged) {
                changed.forEach(context::wake);
            }
        }

        private Effective effective(@Nullable TopicRef<?> topic, @Nullable LimitOverride override) {
            long staticLimit = topic != null ? context.topicSetting(topic, PER_WINDOW).orElse(0L) : 0L;
            Duration staticWindow = topic != null ? context.topicSetting(topic, WINDOW).orElse(WINDOW.defaultValue()) : WINDOW.defaultValue();
            Mode staticMode = topic != null ? context.topicSetting(topic, MODE).orElse(Mode.SLIDING) : Mode.SLIDING;
            long perWindow = override != null ? override.perWindow() : staticLimit;
            Duration window = override != null && override.window() != null ? override.window() : staticWindow;
            Mode mode = override != null && override.mode() != null ? override.mode() : staticMode;
            return new Effective(perWindow, window, mode);
        }

        private Map<String, TopicRef<?>> registeredTopics() {
            Map<String, TopicRef<?>> byName = new LinkedHashMap<>();
            for (TopicRef<?> topic : context.topics()) {
                byName.put(topic.name(), topic);
            }
            return byName;
        }

        private OperatorView.@Nullable TopicState topicState(@Nullable TopicRef<?> ref, @Nullable LimitOverride override) {
            long staticLimit = ref != null ? context.topicSetting(ref, PER_WINDOW).orElse(0L) : 0L;
            if (override == null && staticLimit <= 0) {
                return null;
            }
            Effective effective = effective(ref, override);
            String base = formatLimit(effective.perWindow(), effective.window());
            String status;
            if (effective.perWindow() == 0) {
                status = "unlimited (override)";
            } else if (override != null && effective.mode() == Mode.STRICT) {
                status = base + " (strict, override)";
            } else if (override != null) {
                status = base + " (override)";
            } else if (effective.mode() == Mode.STRICT) {
                status = base + " (strict)";
            } else {
                status = base;
            }
            return new OperatorView.TopicState(status, override != null ? Set.of("set-override", "clear-override") : Set.of("set-override"));
        }

        /** Every topic with a cluster rate limit or runtime override, with usage and clear-override. */
        OperatorView view() {
            return new OperatorView() {
                @Override
                public String name() {
                    return "rate-limit";
                }

                @Override
                public String title() {
                    return "Cluster rate limits";
                }

                @Override
                public String note() {
                    return "Topics with a cluster rate limit or an active runtime override. Current usage comes from the shared counter across every node.";
                }

                @Override
                public List<Column> columns() {
                    return List.of(
                        Column.of("topic", "Topic", Column.Kind.TOPIC),
                        Column.of("mode", "Mode", Column.Kind.CODE),
                        Column.text("limit", "Limit"),
                        Column.text("used", "Current usage"),
                        Column.of("override", "Override", Column.Kind.FLAG),
                        Column.text("version", "Override version"));
                }

                @Override
                public List<Row> rows() {
                    List<ExtensionEntry> entries = context.transact("Reading cluster rate limits", transaction -> data.list(transaction, ""));
                    long now = context.clock().millis();
                    Map<String, LimitOverride> storedOverrides = new LinkedHashMap<>();
                    Map<String, String> storedCounters = new LinkedHashMap<>();
                    for (ExtensionEntry entry : entries) {
                        if (entry.key().startsWith(OVERRIDE_PREFIX)) {
                            String topic = entry.key().substring(OVERRIDE_PREFIX.length());
                            storedOverrides.put(topic, decodeOverride(topic, entry));
                        } else {
                            storedCounters.put(entry.key(), entry.value());
                        }
                    }
                    Map<String, TopicRef<?>> registered = registeredTopics();
                    Set<String> topics = new TreeSet<>(storedOverrides.keySet());
                    for (TopicRef<?> ref : registered.values()) {
                        if (context.topicSetting(ref, PER_WINDOW).orElse(0L) > 0) {
                            topics.add(ref.name());
                        }
                    }
                    List<Row> rows = new ArrayList<>();
                    for (String topic : topics) {
                        LimitOverride override = storedOverrides.get(topic);
                        Effective effective = effective(registered.get(topic), override);
                        String rawCounter = storedCounters.get(topic);
                        long used = rawCounter == null ? 0L
                            : SharedWindows.decode(rawCounter, effective.mode()).used(now, effective.window().toMillis());
                        Map<String, Object> values = new LinkedHashMap<>();
                        values.put("topic", topic);
                        values.put("mode", effective.mode().name().toLowerCase(Locale.ROOT));
                        values.put("limit", formatLimit(effective.perWindow(), effective.window()));
                        values.put("used", effective.perWindow() > 0 ? used + " / " + effective.perWindow() : String.valueOf(used));
                        values.put("override", override != null);
                        if (override != null) {
                            values.put("version", override.version());
                        }
                        rows.add(new Row(topic, values, override != null ? Set.of("set-override", "clear-override") : Set.of("set-override")));
                    }
                    return rows;
                }

                @Override
                public @Nullable TopicState topic(String topic) {
                    LimitOverride override = override(topic).orElse(null);
                    return topicState(registeredTopics().get(topic), override);
                }

                @Override
                public Map<String, TopicState> topics(Set<String> topics) {
                    Map<String, LimitOverride> storedOverrides = readOverrides("Reading rate limit overrides");
                    Map<String, TopicRef<?>> registered = registeredTopics();
                    Map<String, TopicState> states = new LinkedHashMap<>();
                    for (String topic : topics) {
                        TopicState state = topicState(registered.get(topic), storedOverrides.get(topic));
                        if (state != null) {
                            states.put(topic, state);
                        }
                    }
                    return states;
                }

                @Override
                public List<Action> actions() {
                    return List.of(
                        Action.withParameters("set-override", "Set override",
                            "Persist a live cluster-wide rate limit override for this topic. Set claims per window to 0 to disable the limit.",
                            List.of(
                                Parameter.required("perWindow", "Claims per window (0 = unlimited)").withPlaceholder("100"),
                                Parameter.optional("window", "Window duration (blank = keep configured)").withPlaceholder("1m"),
                                Parameter.optional("mode", "Mode (blank = keep configured)").withOptions(List.of("", "sliding", "strict"))
                            ),
                            (topic, params) -> {
                                String rawPerWindow = params.get("perWindow");
                                if (rawPerWindow == null || rawPerWindow.isBlank()) {
                                    throw new IllegalArgumentException("perWindow is required");
                                }
                                long perWindow = Long.parseLong(rawPerWindow.trim());
                                String rawWindow = params.get("window");
                                Duration window = rawWindow == null || rawWindow.isBlank() ? null : WINDOW.parse(rawWindow.trim());
                                String rawMode = params.get("mode");
                                Mode mode = rawMode == null || rawMode.isBlank() ? null : parseMode(rawMode.trim());
                                setOverride(topic, perWindow, window, mode, null);
                            }),
                        Action.of("clear-override", "Clear override",
                            "Remove the runtime rate limit override for this topic and revert to its configured settings.", topic -> {
                                if (!clearOverride(topic, null)) {
                                    throw new IllegalStateException("No active rate limit override for " + topic);
                                }
                            }));
                }
            };
        }

        private record Effective(long perWindow, Duration window, Mode mode) {
        }
    }

    private static String encodeOverride(long perWindow, @Nullable Duration window, @Nullable Mode mode) {
        return perWindow + " " + (window == null ? "-" : window.toMillis()) + " "
            + (mode == null ? "-" : mode.name().toLowerCase(Locale.ROOT));
    }

    private static LimitOverride decodeOverride(String topic, ExtensionEntry entry) {
        String[] parts = entry.value().trim().split(" ", -1);
        if (parts.length != 3) {
            throw new IllegalStateException("A cluster rate limit override for " + topic + " is stored as something else: " + entry.value());
        }
        try {
            long perWindow = Long.parseLong(parts[0]);
            Duration window = parts[1].equals("-") ? null : Duration.ofMillis(Long.parseLong(parts[1]));
            Mode mode = parts[2].equals("-") ? null : parseMode(parts[2]);
            return new LimitOverride(topic, perWindow, window, mode, entry.version(), entry.updatedAt());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("A cluster rate limit override for " + topic + " is stored as something else: " + entry.value(), e);
        }
    }

    private static String formatLimit(long perWindow, Duration window) {
        if (perWindow <= 0) {
            return "unlimited";
        }
        return perWindow + " / " + formatDuration(window);
    }

    private static String formatDuration(Duration window) {
        long millis = window.toMillis();
        if (millis % 86_400_000L == 0) {
            return (millis / 86_400_000L) + "d";
        }
        if (millis % 3_600_000L == 0) {
            return (millis / 3_600_000L) + "h";
        }
        if (millis % 60_000L == 0) {
            return (millis / 60_000L) + "m";
        }
        if (millis % 1_000L == 0) {
            return (millis / 1_000L) + "s";
        }
        return millis + "ms";
    }

    private static Mode parseMode(String text) {
        return switch (text.trim().toLowerCase(Locale.ROOT)) {
            case "sliding" -> Mode.SLIDING;
            case "strict" -> Mode.STRICT;
            default -> throw new IllegalArgumentException("cluster.mode takes sliding or strict, not " + text);
        };
    }

    private static String topicName(String topic) {
        Objects.requireNonNull(topic, "topic");
        if (topic.isBlank()) {
            throw new IllegalArgumentException("a topic name must not be blank");
        }
        return topic;
    }

    private static void window(Duration window) {
        if (window.toMillis() < 1) {
            throw new IllegalArgumentException("a rate limit window must be at least a millisecond, not " + window);
        }
    }

    private static void nonNegative(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("a rate limit must not be negative, not " + value);
        }
    }
}
