package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.sql.DataSource;

import io.github.khopland.pgtasks.BatchHandler;
import io.github.khopland.pgtasks.BatchResource;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.SchemaMode;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.EffectiveSettings.Setting;
import io.github.khopland.pgtasks.engine.EffectiveSettings.Source;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.SettingKey;
import io.github.khopland.pgtasks.spi.Notifier;
import io.github.khopland.pgtasks.spi.StoreProvider;
import io.github.khopland.pgtasks.spi.TaskStore;
import io.github.khopland.pgtasks.spi.TransactionBinding;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Builds an engine from configurers. Settings come in layers, each overriding the one before:
 * built-in defaults, global defaults, the module's defaults, the topic's options, and overrides
 * (per-environment values such as YAML). Everything is merged and validated in {@link #build()}
 * before anything starts.
 *
 * <pre>{@code
 * TaskEngine engine = TaskEngine.builder()
 *     .dataSource(dataSource)              // or .store(new InMemoryTaskStore()) for local runs and tests
 *     .configure(notifyTasks)
 *     .configure(assessmentTasks)
 *     .build();
 * }</pre>
 */
public final class TaskEngineBuilder {

    private static final Logger LOGGER = LoggerFactory.getLogger(TaskEngineBuilder.class);

    private static final String NO_STORE = "No task store. Give the builder a DataSource for Postgres (with pgtasks-postgres on the "
        + "classpath), or choose the in-memory store explicitly with .store(new InMemoryTaskStore()); in Spring, "
        + "pgtasks.store=memory. The in-memory store is never chosen automatically, because it loses every task on restart.";

    private static final List<Outcome> EPHEMERAL_OUTCOMES = List.of(Outcome.SUCCEEDED, Outcome.FILTERED, Outcome.REDUNDANT, Outcome.EXPIRED);

    private record Named<T>(String name, T value) {
    }

    /** A topic a module pushes to, from {@link TaskRegistry#pushesTo}. */
    private record Declared(TopicRef<?> ref, String module) {
    }

    private @Nullable TaskStore store;
    private @Nullable DataSource dataSource;
    private String node = "node";
    private final Map<String, String> storeOptions = new HashMap<>();
    private final List<Named<TaskConfigurer>> configurers = new ArrayList<>();
    private final List<Named<TaskGlobals>> globals = new ArrayList<>();
    private Map<String, String> overrides = Map.of();
    private @Nullable Duration heartbeat;
    private @Nullable Duration expiry;
    private @Nullable Integer maxPayloadLength;
    private TransactionBinding transactions = TransactionBinding.none();
    private TaskObserver observer = TaskObserver.NONE;
    private final List<Extension> extensions = new ArrayList<>();
    /** Engine-wide extension settings set in code, by name, and their keys. */
    private final Map<String, Object> engineValues = new LinkedHashMap<>();
    private final Map<String, SettingKey<?>> engineKeys = new LinkedHashMap<>();
    private @Nullable String version;
    private @Nullable PayloadCodecs fallbackCodecs;
    private boolean topicsCreatedOnPush;
    private boolean notifications = true;
    private @Nullable Notifier notifier;
    private final Map<Class<?>, PayloadCodec<?>> codecs = new HashMap<>();
    private List<String> includedTopics = List.of();
    private List<String> excludedTopics = List.of();

    /** A topic name, or a pattern in which {@code *} stands for any run of characters. */
    private static final Pattern TOPIC_PATTERN = Pattern.compile("[a-z0-9*][a-z0-9._*-]{0,199}");

    TaskEngineBuilder() {
    }

    /** Tasks live in this database, through the store a provider on the classpath offers for it. */
    public TaskEngineBuilder dataSource(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource);
        return this;
    }

    /** This node's name, shown in pgtasks.node and in logs, such as the application's name; {@code node} by default. */
    public TaskEngineBuilder node(String name) {
        this.node = Objects.requireNonNull(name);
        return this;
    }

    /** An explicit store, such as the in-memory store. */
    public TaskEngineBuilder store(TaskStore store) {
        this.store = Objects.requireNonNull(store);
        return this;
    }

    /** How the store from {@link #dataSource} treats its schema at startup: {@link SchemaMode#MIGRATE} by default. */
    public TaskEngineBuilder schemaMode(SchemaMode mode) {
        storeOptions.put("schema-mode", Objects.requireNonNull(mode, "mode").label());
        return this;
    }

    /**
     * The Postgres schema the tasks live in, {@code pgtasks} by default: a plain lowercase identifier.
     * Applications that share a database each use their own; their notifications stay apart too.
     * Like {@link #schemaMode}, only for the store made from {@link #dataSource}.
     */
    public TaskEngineBuilder schema(String schema) {
        storeOptions.put("schema", Objects.requireNonNull(schema, "schema"));
        return this;
    }

    /**
     * Store-provider-specific option forwarded to {@link StoreProvider#create(DataSource, Map)}
     * (for example Postgres history layout options such as {@code history=partitioned},
     * {@code partition-duration=P1D}, {@code partitions-ahead=7}, {@code evacuate-to-archive=true},
     * {@code archive-topics=audit}). Like {@link #schemaMode} and {@link #schema}, only for a store
     * created from {@link #dataSource}.
     */
    public TaskEngineBuilder storeOption(String key, String value) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(value, "value");
        storeOptions.put(key, value);
        return this;
    }

    /**
     * Maximum encoded payload length in characters allowed on any push, coalesce, or merge;
     * overrides {@link GlobalOptions#maxPayloadLength(int)}. {@code 0} imposes no limit.
     */
    public TaskEngineBuilder maxPayloadLength(int characters) {
        if (characters < 0) {
            throw new IllegalArgumentException("maxPayloadLength must not be negative, not " + characters);
        }
        this.maxPayloadLength = characters;
        return this;
    }

    /** A module's topics, named after the configurer's class. */
    public TaskEngineBuilder configure(TaskConfigurer configurer) {
        return configure(nameOf(configurer), configurer);
    }

    /** @param name shown in errors and in the effective settings, such as a Spring bean name */
    public TaskEngineBuilder configure(String name, TaskConfigurer configurer) {
        configurers.add(new Named<>(name, Objects.requireNonNull(configurer)));
        return this;
    }

    /** The engine-wide options, at most one per engine; named after its class. */
    public TaskEngineBuilder globals(TaskGlobals globals) {
        return globals(nameOf(globals), globals);
    }

    /** The engine-wide options, at most one per engine, under this name in errors. */
    public TaskEngineBuilder globals(String name, TaskGlobals globals) {
        this.globals.add(new Named<>(name, Objects.requireNonNull(globals)));
        return this;
    }

    /**
     * Per-environment overrides, as flat properties: {@code topics.<topic>.concurrency},
     * {@code topics.<topic>.batch-size}, {@code ordering}, {@code poll-interval},
     * {@code batch-deadline}, {@code keep-last-output}, {@code last-output-retention}, {@code retry.max-attempts} (a number or
     * {@code forever}), {@code retry.give-up-after} (such as 7d, or {@code never}),
     * {@code retry.first-backoff}, {@code retry.max-backoff}, {@code retain.<outcome>}; an
     * extension's per-topic settings by their names, and its engine-wide ones as
     * {@code extensions.<name>}. An unknown topic or key fails the build,
     * and so do overrides that contradict each other: {@code retry.max-attempts} with
     * {@code retry.give-up-after}, or a first backoff above the max backoff. A first backoff alone
     * above the code's max backoff raises the max with it; a max backoff alone below the code's
     * first backoff lowers the first.
     */
    public TaskEngineBuilder overrides(Map<String, String> overrides) {
        this.overrides = Map.copyOf(overrides);
        return this;
    }

    /**
     * Per-environment heartbeat settings, over what a {@link TaskGlobals} sets: how often this node
     * records that it is alive, and how long a node may stay silent before another requeues its
     * tasks. A null keeps the code's value (15 s and 10 minutes by default). The expiry must be
     * longer than the interval; keep it several intervals long, so a short pause isn't taken for
     * a dead node.
     */
    public TaskEngineBuilder heartbeat(@Nullable Duration interval, @Nullable Duration expiry) {
        this.heartbeat = interval;
        this.expiry = expiry;
        return this;
    }

    /**
     * How to find the application transaction that {@code tasks.push(...)} joins, such as
     * {@link JdbcTransactions}, {@link LocalTransactions} or the Spring starter's. Without one,
     * {@code tasks.push(...)} throws, and pushes go through {@code on(connection)} or
     * {@code independently()}.
     */
    public TaskEngineBuilder transactions(TransactionBinding transactions) {
        this.transactions = Objects.requireNonNull(transactions);
        return this;
    }

    /**
     * For module tests: a push to a topic that doesn't exist creates it, instead of failing, so a
     * test that runs one module's topics can push to another module's and assert what was pushed.
     * Nothing processes such a topic. Never in production, where a misspelt topic would quietly
     * collect tasks.
     * The topic is created in a short transaction of its own, on a second connection, so it stays
     * even if the push's transaction rolls back.
     */
    public TaskEngineBuilder topicsCreatedOnPush(boolean create) {
        this.topicsCreatedOnPush = create;
        return this;
    }

    /**
     * The application's version, recorded with this node in pgtasks.node.
     */
    public TaskEngineBuilder version(@Nullable String version) {
        this.version = version;
        return this;
    }

    /** Codecs for payload types without one of their own, such as JSON; see {@link PayloadCodecs}. */
    public TaskEngineBuilder codecs(@Nullable PayloadCodecs codecs) {
        this.fallbackCodecs = codecs;
        return this;
    }

    /**
     * Sees pushes and batches, for metrics and tracing, such as pgtasks-micrometer's. Called again,
     * it adds another: every observer sees everything.
     */
    @SuppressWarnings("ReferenceEquality") // NONE is the one no-op instance
    public TaskEngineBuilder observer(TaskObserver observer) {
        Objects.requireNonNull(observer);
        this.observer = this.observer == TaskObserver.NONE ? observer : TaskObserver.composite(List.of(this.observer, observer));
        return this;
    }

    /**
     * Sets an engine-wide setting an extension declares in {@link Extension#engineSettings()},
     * over the key's default; an override ({@code extensions.<name>}) wins over this.
     *
     * @throws IllegalArgumentException if the value doesn't pass the key's check
     */
    public <T> TaskEngineBuilder set(SettingKey<T> key, T value) {
        Objects.requireNonNull(key, "key");
        engineValues.put(key.name(), key.checked(Objects.requireNonNull(value, key.name())));
        engineKeys.put(key.name(), key);
        return this;
    }

    /** Adds features from outside the core; installed in this order when the engine is built. */
    public TaskEngineBuilder extension(Extension... extensions) {
        for (Extension extension : extensions) {
            this.extensions.add(Objects.requireNonNull(extension, "extension"));
        }
        return this;
    }

    /**
     * Processes only these of the topics registered by name on this node; the others stay
     * registered, so they exist in the store and take pushes, but this node runs no worker for
     * them: it claims none of their tasks, and isn't woken for them. Housekeeping and extensions'
     * jobs run as before. For one application deployed several times over, each deployment
     * processing its own share of the topics, such as a fast and a heavy worker pool.
     *
     * <p>Each entry is a topic's name, or a pattern in which {@code *} stands for any run of
     * characters, such as {@code reports.*}; each must match at least one topic registered by name,
     * or the build fails. None, the default, processes every registered topic. With
     * {@link #excludeTopics}, a topic is processed if it is included and not excluded: exclude
     * wins. Replaces what an earlier call set.
     */
    public TaskEngineBuilder includeTopics(Collection<String> topics) {
        this.includedTopics = List.copyOf(topics);
        return this;
    }

    /** As {@link #includeTopics(Collection)}. */
    public TaskEngineBuilder includeTopics(String... topics) {
        return includeTopics(List.of(topics));
    }

    /**
     * Doesn't process these of the topics registered by name on this node, which stay registered
     * and take pushes; other nodes process them. As in {@link #includeTopics}, each entry is a
     * name or a pattern with {@code *}, and must match at least one topic registered by name, or
     * the build fails; exclude wins over include. Replaces what an earlier call set.
     */
    public TaskEngineBuilder excludeTopics(Collection<String> topics) {
        this.excludedTopics = List.copyOf(topics);
        return this;
    }

    /** As {@link #excludeTopics(Collection)}. */
    public TaskEngineBuilder excludeTopics(String... topics) {
        return excludeTopics(List.of(topics));
    }

    /** Wake-ups; by default the store's own, such as LISTEN/NOTIFY on Postgres. */
    public TaskEngineBuilder notifier(@Nullable Notifier notifier) {
        this.notifier = notifier;
        return this;
    }

    /** Off: rely on polling alone. */
    public TaskEngineBuilder notifications(boolean enabled) {
        this.notifications = enabled;
        return this;
    }

    /**
     * How payloads of this type are stored, in every topic. A configurer that gives the type a
     * codec of its own ({@link TaskRegistry#codec}) must give this one, or the build fails.
     */
    public <T> TaskEngineBuilder codec(Class<T> type, PayloadCodec<T> codec) {
        codecs.put(type, Objects.requireNonNull(codec));
        return this;
    }

    private static String nameOf(Object configurer) {
        String name = configurer.getClass().getSimpleName();
        int lambda = name.indexOf("$$Lambda");
        return lambda < 0 ? name : name.substring(0, lambda);
    }

    /** One topic as registered, before overrides. */
    private static final class TopicSpec<T> {
        final String name;
        final Class<T> type;
        final BatchHandler<T> handler;
        final String module;
        final Spec spec;

        TopicSpec(String name, Class<T> type, BatchHandler<T> handler, String module, Spec spec) {
            this.name = name;
            this.type = type;
            this.handler = handler;
            this.module = module;
            this.spec = spec;
        }
    }

    /** Collects options into values with their source. */
    private static final class Spec implements TopicOptions {
        final Map<String, Object> values = new LinkedHashMap<>();
        final Map<String, Source> sources = new LinkedHashMap<>();
        final List<BatchResource<?>> resources = new ArrayList<>();
        /** Extension settings set through {@link #set(SettingKey, Object)}, by name. */
        final Map<String, SettingKey<?>> keys = new LinkedHashMap<>();
        Source layer;

        Spec(Source layer) {
            this.layer = layer;
        }

        Spec set(String key, Object value) {
            values.put(key, Objects.requireNonNull(value, key));
            sources.put(key, layer);
            return this;
        }

        Spec apply(Source layer, Consumer<TopicOptions> options) {
            Source previous = this.layer;
            this.layer = layer;
            try {
                options.accept(this);
            } finally {
                this.layer = previous;
            }
            return this;
        }

        @Override
        public TopicOptions batchSize(int tasks) {
            return set("batch-size", positive("batch-size", tasks));
        }

        @Override
        public TopicOptions concurrency(int batches) {
            return set("concurrency", positive("concurrency", batches));
        }

        @Override
        public TopicOptions ordering(Ordering ordering) {
            return set("ordering", ordering);
        }

        @Override
        public TopicOptions retry(Retry retry) {
            return set("retry", retry);
        }

        @Override
        public TopicOptions maxActivePerGroup(int tasks) {
            return set("max-active-per-group", positive("max-active-per-group", tasks));
        }

        @Override
        public TopicOptions batchDeadline(Duration deadline) {
            return set("batch-deadline", deadline);
        }

        @Override
        public TopicOptions pollInterval(Duration interval) {
            return set("poll-interval", interval);
        }

        @Override
        public <T> TopicOptions set(SettingKey<T> key, T value) {
            keys.put(key.name(), key);
            return set(key.name(), key.checked(Objects.requireNonNull(value, key.name())));
        }

        @Override
        public TopicOptions resources(BatchResource<?>... resources) {
            this.resources.addAll(List.of(resources));
            return this;
        }

        @Override
        public TopicOptions retain(Outcome outcome, Retention retention) {
            return set("retain." + outcome.label(), TopicSettings.checkRetention(outcome, retention));
        }

        @Override
        public TopicOptions retainForever(Outcome outcome) {
            return retain(outcome, Retention.forever());
        }

        @Override
        public TopicOptions ephemeral() {
            EPHEMERAL_OUTCOMES.forEach(outcome -> retain(outcome, Retention.none()));
            return this;
        }

        @Override
        public TopicOptions keepLastOutput(boolean keep) {
            return set("keep-last-output", keep);
        }

        @Override
        public TopicOptions lastOutputRetention(Retention retention) {
            return set("last-output-retention", TopicSettings.checkLastOutputRetention(retention));
        }

        private static int positive(String key, int value) {
            if (value < 1) {
                throw new IllegalArgumentException(key + " must be at least 1, was " + value);
            }
            return value;
        }
    }

    private final class Globals implements GlobalOptions, GlobalOptions.HousekeepingOptions {
        EngineSettings settings = EngineSettings.defaults(node);
        final Spec defaults = new Spec(Source.GLOBAL_DEFAULTS);

        @Override
        public GlobalOptions heartbeat(Duration interval, Duration expiry) {
            settings = settings.withHeartbeat(interval, expiry);
            return this;
        }

        /** Whether maxInFlightBatches was set, rather than worked out from the pool's size. */
        boolean inFlightSet;

        @Override
        public GlobalOptions maxInFlightBatches(int batches) {
            settings = settings.withMaxInFlightBatches(batches);
            inFlightSet = true;
            return this;
        }

        @Override
        public GlobalOptions maxPayloadLength(int characters) {
            settings = settings.withMaxPayloadLength(characters);
            return this;
        }

        @Override
        public GlobalOptions defaults(Consumer<TopicOptions> defaults) {
            this.defaults.apply(Source.GLOBAL_DEFAULTS, defaults);
            return this;
        }

        @Override
        public GlobalOptions housekeeping(Consumer<HousekeepingOptions> housekeeping) {
            housekeeping.accept(this);
            return this;
        }

        @Override
        public HousekeepingOptions retain(Outcome outcome, Retention retention) {
            defaults.retain(outcome, retention);
            return this;
        }

        @Override
        public HousekeepingOptions retainForever(Outcome outcome) {
            return retain(outcome, Retention.forever());
        }

        @Override
        public HousekeepingOptions ephemeral() {
            defaults.ephemeral();
            return this;
        }

        @Override
        public HousekeepingOptions promoteEvery(Duration interval) {
            settings = settings.withPromoteInterval(interval);
            return this;
        }

        @Override
        public HousekeepingOptions snapshotCountsEvery(Duration interval) {
            settings = settings.withSnapshotInterval(interval);
            return this;
        }

        @Override
        public HousekeepingOptions purgeEvery(Duration interval) {
            settings = settings.withPurgeInterval(interval);
            return this;
        }

        @Override
        public HousekeepingOptions expiries(int deadLetterAt, Duration backoff) {
            settings = settings.withExpiries(new TaskStore.Expiries(deadLetterAt, backoff));
            return this;
        }
    }

    /**
     * Merges and checks every configurer, override and extension, and builds the engine, not yet
     * started.
     *
     * @throws IllegalStateException listing every problem found, such as a topic two configurers
     *                               register, an override for a topic nobody defines, or a payload
     *                               type without a codec
     */
    public TaskEngine build() {
        List<String> problems = new ArrayList<>();
        if (store == null && dataSource == null) {
            throw new IllegalStateException(NO_STORE);
        }
        if (store != null && dataSource != null) {
            problems.add("Give the builder either a DataSource or a store, not both");
        }
        if (store != null && !storeOptions.isEmpty()) {
            problems.add("schemaMode(...), schema(...) and storeOption(...) set up the store the builder makes from a DataSource, and an explicit store "
                + "ignores them: give the store its own, such as new PostgresTaskStore(dataSource, mode, schema)");
        }
        if (globals.size() > 1) {
            problems.add("At most one TaskGlobals per engine, found " + globals.stream().map(Named::name).toList());
        }
        Globals global = new Globals();
        globals.forEach(each -> each.value().configure(global));
        if (heartbeat != null || expiry != null) {
            Duration interval = heartbeat != null ? heartbeat : global.settings.heartbeat();
            Duration silence = expiry != null ? expiry : global.settings.expiry();
            try {
                global.heartbeat(interval, silence);
            } catch (IllegalArgumentException e) {
                problems.add("Heartbeat " + interval + " with node expiry " + silence + ": " + e.getMessage());
            }
        }
        if (maxPayloadLength != null) {
            global.maxPayloadLength(maxPayloadLength);
        }

        Map<String, TopicSpec<?>> topics = new LinkedHashMap<>();
        Map<Class<?>, PayloadCodec<?>> allCodecs = new HashMap<>(codecs);
        List<Declared> declared = new ArrayList<>();
        // Extensions' own topics, as modules named after them; their handlers get the engine's
        // context once the extension is installed in it, at the end of the build.
        List<AtomicReference<@Nullable ExtensionContext>> contexts = new ArrayList<>();
        List<Named<TaskConfigurer>> modules = new ArrayList<>(configurers);
        for (Extension extension : extensions) {
            AtomicReference<@Nullable ExtensionContext> slot = new AtomicReference<>();
            contexts.add(slot);
            Supplier<ExtensionContext> context = () -> {
                ExtensionContext installed = slot.get();
                if (installed == null) {
                    throw new IllegalStateException("Extension " + extension.name() + " isn't installed in the engine yet");
                }
                return installed;
            };
            modules.add(new Named<>(extension.name(), tasks -> extension.topics(tasks, context)));
        }
        for (Named<TaskConfigurer> configurer : modules) {
            Spec moduleDefaults = new Spec(Source.MODULE_DEFAULTS);
            List<TopicSpec<?>> registered = new ArrayList<>();
            configurer.value().configure(new TaskRegistry() {
                @Override
                public TaskRegistry defaults(Consumer<TopicOptions> defaults) {
                    moduleDefaults.apply(Source.MODULE_DEFAULTS, defaults);
                    return this;
                }

                @Override
                public <T> TaskRegistry topic(TopicRef<T> topic, BatchHandler<T> handler, Consumer<TopicOptions> options) {
                    Spec spec = new Spec(Source.TOPIC);
                    options.accept(spec);
                    registered.add(new TopicSpec<>(topic.name(), topic.payloadType(), Objects.requireNonNull(handler, "handler"), configurer.name(), spec));
                    return this;
                }

                @Override
                public TaskRegistry pushesTo(TopicRef<?>... refs) {
                    for (TopicRef<?> ref : refs) {
                        declared.add(new Declared(Objects.requireNonNull(ref, "topic"), configurer.name()));
                    }
                    return this;
                }

                @Override
                public <T> TaskRegistry codec(Class<T> type, PayloadCodec<T> codec) {
                    PayloadCodec<?> previous = allCodecs.putIfAbsent(type, codec);
                    if (previous != null && !previous.equals(codec)) {
                        problems.add("Two codecs for " + type.getName() + ", one from " + configurer.name());
                    }
                    return this;
                }


            });
            for (TopicSpec<?> topic : registered) {
                TopicSpec<?> previous = topics.putIfAbsent(topic.name, topic);
                if (previous != null) {
                    problems.add("Topic " + topic.name + " is registered by both " + previous.module + " and " + topic.module);
                }
                // Module defaults sit below the topic's own options.
                moduleDefaults.values.forEach((key, value) -> {
                    if (!topic.spec.values.containsKey(key)) {
                        topic.spec.values.put(key, value);
                        topic.spec.sources.put(key, Source.MODULE_DEFAULTS);
                    }
                });
                moduleDefaults.keys.forEach(topic.spec.keys::putIfAbsent);
                // Global defaults' resources first, then the module's, then the topic's own.
                topic.spec.resources.addAll(0, moduleDefaults.resources);
                topic.spec.resources.addAll(0, global.defaults.resources);
            }
        }

        Map<String, Map<String, String>> topicOverrides = new LinkedHashMap<>();
        Map<String, String> engineOverrides = new TreeMap<>();
        splitOverrides(topics.keySet(), topicOverrides, engineOverrides, problems);
        Map<String, SettingKey<?>> keys = settingKeys(global, topics.values(), problems);
        Map<String, Object> engineSettingValues = new LinkedHashMap<>();
        Map<String, Setting> engineSettingReport = new LinkedHashMap<>();
        engineSettings(keys, engineOverrides, engineSettingValues, engineSettingReport, problems);

        List<Topic<?>> resolved = new ArrayList<>();
        List<EffectiveSettings> effective = new ArrayList<>();
        Map<String, Map<String, Object>> extensionSettings = new LinkedHashMap<>();
        for (TopicSpec<?> topic : topics.values()) {
            Map<String, Object> values = new LinkedHashMap<>();
            Map<String, Source> sources = new LinkedHashMap<>();
            layer(values, sources, defaults(), Source.DEFAULT);
            keys.values().forEach(key -> {
                values.put(key.name(), key.defaultValue());
                sources.put(key.name(), Source.DEFAULT);
            });
            layer(values, sources, global.defaults.values, Source.GLOBAL_DEFAULTS);
            topic.spec.values.forEach((key, value) -> {
                values.put(key, value);
                sources.put(key, topic.spec.sources.get(key));
            });
            Map<String, String> own = topicOverrides.getOrDefault(topic.name, Map.of());
            String conflict = retryConflict(own);
            if (conflict != null) {
                problems.add("topics." + topic.name + ": " + conflict);
            }
            if (own.containsKey("ephemeral")) {
                try {
                    boolean ephemeral = parseBoolean(Objects.requireNonNull(own.get("ephemeral")));
                    for (Outcome outcome : EPHEMERAL_OUTCOMES) {
                        String key = "retain." + outcome.label();
                        Retention policy = ephemeral
                            ? Retention.none()
                            : TopicSettings.DEFAULT_RETENTION.getOrDefault(outcome, Retention.forever());
                        values.put(key, policy);
                        sources.put(key, Source.OVERRIDE);
                    }
                } catch (IllegalArgumentException e) {
                    problems.add("topics." + topic.name + ".ephemeral: " + e.getMessage());
                }
            }
            own.forEach((key, value) -> {
                if (key.equals("ephemeral")) {
                    return;
                }
                try {
                    SettingKey<?> extensionKey = keys.get(key);
                    Object parsed = extensionKey != null ? extensionKey.parse(value) : parseOverride(key, value, setting(values, "retry", Retry.class));
                    // Each retry.* key changes one part of the retry policy, which is one setting.
                    String setting = key.startsWith("retry.") ? "retry" : key;
                    values.put(setting, parsed);
                    sources.put(setting, Source.OVERRIDE);
                } catch (IllegalArgumentException | DateTimeParseException e) {
                    problems.add("topics." + topic.name + "." + key + ": " + e.getMessage());
                }
            });
            Map<String, Object> extensionValues = new LinkedHashMap<>();
            keys.forEach((name, key) -> {
                Object value = values.get(name);
                if (value != null && !Source.OVERRIDE.equals(sources.get(name))) {
                    // Set in code, maybe with another key of the same name: the declared key's check applies.
                    try {
                        key.checked(value);
                    } catch (IllegalArgumentException e) {
                        problems.add("topics." + topic.name + ": " + e.getMessage());
                    }
                }
                extensionValues.put(name, value);
            });
            extensionSettings.put(topic.name, extensionValues);
            try {
                resolved.add(build(topic, values, allCodecs, fallbackCodecs));
            } catch (IllegalArgumentException e) {
                problems.add("Topic " + topic.name + " (" + topic.module + "): " + e.getMessage());
            }
            Map<String, Setting> report = new TreeMap<>();
            values.forEach((key, value) -> report.put(key, new Setting(
                key.equals("max-active-per-group") && Integer.valueOf(0).equals(value) ? "unlimited" : describe(value),
                Objects.requireNonNull(sources.get(key)))));
            effective.add(new EffectiveSettings(topic.name, topic.module, report));
        }
        Map<String, Declared> pushedTo = new LinkedHashMap<>();
        for (Declared each : declared) {
            Declared other = pushedTo.putIfAbsent(each.ref().name(), each);
            TopicSpec<?> owner = topics.get(each.ref().name());
            if (other != null && other.ref().payloadType() != each.ref().payloadType()) {
                problems.add("Topic " + each.ref() + " is pushed to with payload type " + other.ref().payloadType().getName() + " by " + other.module()
                    + " and " + each.ref().payloadType().getName() + " by " + each.module());
            } else if (owner != null && owner.type != each.ref().payloadType()) {
                problems.add("Topic " + each.ref() + " has payload type " + owner.type.getName() + " in " + owner.module + ", but " + each.module()
                    + " pushes " + each.ref().payloadType().getName());
            }
        }
        Set<String> excluded = excluded(topics.keySet(), problems);
        if (!problems.isEmpty()) {
            throw new IllegalStateException("The task setup is invalid:\n - " + String.join("\n - ", problems));
        }

        TaskStore chosen = store;
        Notifier wakeUps = notifier;
        if (chosen == null) {
            DataSource dataSource = Objects.requireNonNull(this.dataSource, "dataSource");
            StoreProvider provider = ServiceLoader.load(StoreProvider.class).stream()
                .map(ServiceLoader.Provider::get)
                .sorted(Comparator.comparingInt(StoreProvider::order))
                .filter(candidate -> candidate.supports(dataSource))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("No task store supports " + dataSource + "; add pgtasks-postgres to the classpath"));
            chosen = provider.create(dataSource, storeOptions);
            fitToPool(global, provider.poolSize(dataSource));
        }
        if (wakeUps == null && notifications) {
            wakeUps = chosen.notifier();
        }
        EngineSettings settings = global.settings.withNotifier(notifications ? wakeUps : null).withTransactions(transactions).withCodecs(allCodecs).withObserver(observer);
        TaskEngine engine = new TaskEngine(chosen, settings, resolved).withEffectiveSettings(effective).withExtensionSettings(extensionSettings)
            .withEngineSettings(engineSettingValues, engineSettingReport);
        engine.withVersion(version);
        engine.withExcluded(excluded);
        engine.withFallbackCodecs(fallbackCodecs);
        // A codec for every topic modules push to, now rather than at the first push.
        for (Declared each : pushedTo.values()) {
            try {
                engine.defaultTasks().codec(each.ref());
            } catch (IllegalArgumentException e) {
                problems.add("Topic " + each.ref() + ", which " + each.module() + " pushes to: " + e.getMessage()
                    + "; register one with codec(...), or give the builder codecs(...)");
            }
        }
        if (!problems.isEmpty()) {
            throw new IllegalStateException("The task setup is invalid:\n - " + String.join("\n - ", problems));
        }
        engine.withPushedTo(pushedTo.keySet());
        if (topicsCreatedOnPush) {
            engine.withTopicsCreatedOnPush();
        }
        for (int i = 0; i < extensions.size(); i++) {
            Extension extension = extensions.get(i);
            try {
                contexts.get(i).set(engine.install(extension));
            } catch (RuntimeException e) {
                throw new IllegalStateException("Extension " + extension.name() + " could not be installed: " + e.getMessage(), e);
            }
        }
        return engine;
    }

    /**
     * The registered topics this node doesn't process: those {@link #includeTopics} leaves out, and
     * those {@link #excludeTopics} names. Each entry must match a registered topic.
     */
    private Set<String> excluded(Set<String> registered, List<String> problems) {
        Set<String> included = includedTopics.isEmpty() ? registered : matching("includeTopics", includedTopics, registered, problems);
        Set<String> excluded = new TreeSet<>(matching("excludeTopics", excludedTopics, registered, problems));
        registered.stream().filter(topic -> !included.contains(topic)).forEach(excluded::add);
        return excluded;
    }

    private static Set<String> matching(String what, List<String> entries, Set<String> registered, List<String> problems) {
        Set<String> matched = new LinkedHashSet<>();
        for (String entry : entries) {
            if (!TOPIC_PATTERN.matcher(entry).matches()) {
                problems.add(what + ": '" + entry + "' is neither a topic name nor a pattern such as reports.*");
                continue;
            }
            Pattern pattern = Pattern.compile(Arrays.stream(entry.split("\\*", -1)).map(Pattern::quote).collect(Collectors.joining(".*")));
            List<String> found = registered.stream().filter(topic -> pattern.matcher(topic).matches()).toList();
            if (found.isEmpty()) {
                problems.add(what + ": '" + entry + "' matches no topic this node registers with a handler; it registers "
                    + new TreeSet<>(registered));
            }
            matched.addAll(found);
        }
        return matched;
    }

    /** Connections the engine may use besides claims and completions: heartbeat, housekeeping, retention, reloads. */
    private static final int HOUSEKEEPING_CONNECTIONS = 4;

    /**
     * Keeps the engine's store work below the pool's size. Unless set, the node-wide cap on claims
     * and completions talking to the store is half the pool, at most 8; with Spring Boot's
     * default pool of 10 that is 5. A cap set higher than the pool leaves room for is warned about:
     * a heartbeat that waits for a connection long enough lets other nodes requeue this node's
     * tasks while it still runs them.
     */
    private static void fitToPool(Globals global, OptionalInt poolSize) {
        if (poolSize.isEmpty()) {
            return;
        }
        int pool = poolSize.getAsInt();
        if (!global.inFlightSet) {
            int fitted = Math.clamp(pool / 2, 1, global.settings.maxInFlightBatches());
            if (fitted != global.settings.maxInFlightBatches()) {
                global.settings = global.settings.withMaxInFlightBatches(fitted);
                LOGGER.info("At most {} batches claim or complete at once on this node, half the pool's {} connections; set "
                    + "maxInFlightBatches in TaskGlobals to change it", fitted, pool);
            }
        } else if (global.settings.maxInFlightBatches() + HOUSEKEEPING_CONNECTIONS > pool) {
            LOGGER.warn("maxInFlightBatches is {}, and housekeeping needs up to {} more connections, but the pool has {}: heartbeats may "
                + "wait for a connection, and the application's own work too. Lower maxInFlightBatches or grow the pool",
                global.settings.maxInFlightBatches(), HOUSEKEEPING_CONNECTIONS, pool);
        }
    }

    private static Map<String, Object> defaults() {
        TopicSettings defaults = TopicSettings.defaults();
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("batch-size", defaults.batchSize());
        values.put("concurrency", defaults.concurrency());
        values.put("ordering", defaults.ordering());
        values.put("retry", defaults.retry());
        values.put("batch-deadline", defaults.batchDeadline());
        values.put("poll-interval", defaults.pollInterval());
        values.put("keep-last-output", defaults.keepLastOutput());
        values.put("last-output-retention", defaults.lastOutputRetention());
        values.put("max-active-per-group", defaults.maxActivePerGroup());
        for (Outcome outcome : Outcome.values()) {
            values.put("retain." + outcome.label(), defaults.retentionOf(outcome));
        }
        return values;
    }

    private static void layer(Map<String, Object> values, Map<String, Source> sources, Map<String, Object> layer, Source source) {
        layer.forEach((key, value) -> {
            values.put(key, value);
            sources.put(key, source);
        });
    }

    @SuppressWarnings("unchecked")
    private static <T> Topic<T> build(TopicSpec<T> topic, Map<String, Object> values, Map<Class<?>, PayloadCodec<?>> codecs,
                                     @Nullable PayloadCodecs fallback) {
        PayloadCodec<T> codec = (PayloadCodec<T>) codecs.get(topic.type);
        if (codec == null && topic.type == String.class) {
            codec = (PayloadCodec<T>) PayloadCodec.string();
        }
        if (codec == null && fallback != null) {
            codec = (PayloadCodec<T>) fallback.codecFor(topic.type);
        }
        if (codec == null) {
            throw new IllegalArgumentException("no payload codec for " + topic.type.getName() + "; register one with codec(...), or give the builder codecs(...)");
        }
        Map<Outcome, Retention> retention = new EnumMap<>(Outcome.class);
        for (Outcome outcome : Outcome.values()) {
            if (values.get("retain." + outcome.label()) instanceof Retention policy && !policy.isForever()) {
                retention.put(outcome, policy);
            }
        }
        TopicSettings settings = new TopicSettings(
            setting(values, "batch-size", Integer.class),
            setting(values, "concurrency", Integer.class),
            setting(values, "ordering", Ordering.class),
            setting(values, "retry", Retry.class),
            setting(values, "batch-deadline", Duration.class),
            setting(values, "poll-interval", Duration.class),
            retention,
            setting(values, "keep-last-output", Boolean.class),
            setting(values, "last-output-retention", Retention.class),
            setting(values, "max-active-per-group", Integer.class)
        );
        return new Topic<>(TopicRef.of(topic.name, topic.type), topic.handler, codec, settings, topic.spec.resources);
    }

    private void splitOverrides(Set<String> topics, Map<String, Map<String, String>> topicOverrides, Map<String, String> engineOverrides,
                                List<String> problems) {
        for (Map.Entry<String, String> override : new TreeMap<>(overrides).entrySet()) {
            String key = override.getKey();
            if (key.startsWith("extensions.")) {
                engineOverrides.put(key.substring("extensions.".length()), override.getValue());
            } else if (key.startsWith("topics.")) {
                String rest = key.substring("topics.".length());
                String topic = longestPrefix(topics, rest);
                if (topic == null) {
                    problems.add("Override " + key + " names an unknown topic; known topics: " + topics);
                } else {
                    topicOverrides.computeIfAbsent(topic, ignored -> new LinkedHashMap<>()).put(rest.substring(topic.length() + 1), override.getValue());
                }
            } else {
                problems.add("Unknown override " + key + "; overrides start with topics. or extensions.");
            }
        }
    }

    /**
     * The extension settings: those the extensions declare, and those any topic or defaults set.
     * One name means one key; an extension's name can't be the engine's own.
     */
    private Map<String, SettingKey<?>> settingKeys(Globals global, Collection<TopicSpec<?>> topics, List<String> problems) {
        Map<String, SettingKey<?>> keys = new LinkedHashMap<>();
        List<Map<String, SettingKey<?>>> sources = new ArrayList<>();
        for (Extension extension : extensions) {
            Map<String, SettingKey<?>> declared = new LinkedHashMap<>();
            extension.settings().forEach(key -> declared.put(key.name(), key));
            sources.add(declared);
        }
        sources.add(global.defaults.keys);
        topics.forEach(topic -> sources.add(topic.spec.keys));
        for (Map<String, SettingKey<?>> source : sources) {
            source.forEach((name, key) -> {
                SettingKey<?> other = keys.putIfAbsent(name, key);
                if (other != null && !other.equals(key)) {
                    problems.add("Two settings named " + name + ": " + other + " and " + key);
                }
            });
        }
        return keys;
    }

    /**
     * The engine-wide extension settings: each key's default, what the builder set, and an
     * override. A name is one key, not also a per-topic setting's.
     */
    private void engineSettings(Map<String, SettingKey<?>> topicKeys, Map<String, String> overridden, Map<String, Object> values,
                                Map<String, Setting> report, List<String> problems) {
        Map<String, SettingKey<?>> declared = new LinkedHashMap<>();
        for (Extension extension : extensions) {
            for (SettingKey<?> key : extension.engineSettings()) {
                SettingKey<?> other = declared.putIfAbsent(key.name(), key);
                if (other != null && !other.equals(key)) {
                    problems.add("Two engine settings named " + key.name() + ": " + other + " and " + key);
                }
                if (topicKeys.containsKey(key.name())) {
                    problems.add(key.name() + " is both a per-topic and an engine-wide setting; give one another name");
                }
            }
        }
        engineKeys.forEach((name, key) -> {
            SettingKey<?> known = declared.get(name);
            if (known == null) {
                problems.add("The builder sets " + name + ", which no installed extension declares in engineSettings()");
            } else if (!known.equals(key)) {
                problems.add("The builder sets " + name + " with another key than the extension declares: " + key + ", not " + known);
            }
        });
        overridden.forEach((name, text) -> {
            if (!declared.containsKey(name)) {
                problems.add("extensions." + name + ": unknown setting; installed extensions declare " + declared.keySet());
            }
        });
        declared.forEach((name, key) -> {
            Object value = key.defaultValue();
            Source source = Source.DEFAULT;
            if (engineValues.containsKey(name)) {
                value = Objects.requireNonNull(engineValues.get(name));
                source = Source.CODE;
                // Set with a key equal to the declared one, whose check applies too.
                try {
                    key.checked(value);
                } catch (IllegalArgumentException e) {
                    problems.add(e.getMessage());
                }
            }
            String text = overridden.get(name);
            if (text != null) {
                try {
                    value = key.parse(text);
                    source = Source.OVERRIDE;
                } catch (IllegalArgumentException | DateTimeParseException e) {
                    problems.add("extensions." + name + ": " + e.getMessage());
                }
            }
            values.put(name, value);
            report.put(name, new Setting(describe(value), source));
        });
    }

    /** A setting every topic has, from the defaults if nothing else set it. */
    private static <V> V setting(Map<String, Object> values, String key, Class<V> type) {
        return type.cast(Objects.requireNonNull(values.get(key), key));
    }

    private static @Nullable String longestPrefix(Set<String> names, String key) {
        return names.stream().filter(name -> key.startsWith(name + ".")).max(Comparator.comparingInt(String::length)).orElse(null);
    }

    /**
     * Retry overrides that contradict each other. Each one changes a part of the policy the code
     * set, so applied one after another, the last would silently undo the one before.
     */
    private static @Nullable String retryConflict(Map<String, String> overrides) {
        if (overrides.containsKey("retry.max-attempts") && overrides.containsKey("retry.give-up-after")) {
            return "retry.max-attempts and retry.give-up-after both say when to give up; set one";
        }
        String first = overrides.get("retry.first-backoff");
        String max = overrides.get("retry.max-backoff");
        if (first != null && max != null) {
            try {
                if (duration(first).compareTo(duration(max)) > 0) {
                    return "retry.first-backoff (" + first.trim() + ") is above retry.max-backoff (" + max.trim() + ")";
                }
            } catch (DateTimeParseException e) {
                return null; // Reported with the key it is in.
            }
        }
        return null;
    }

    private static Object parseOverride(String key, String value, Retry retry) {
        return switch (key) {
            case "batch-size", "concurrency" -> {
                int number = Integer.parseInt(value.trim());
                if (number < 1) {
                    throw new IllegalArgumentException("must be at least 1");
                }
                yield number;
            }
            case "max-active-per-group" -> {
                if (Set.of("unlimited", "none").contains(value.trim().toLowerCase(Locale.ROOT))) {
                    yield 0;
                }
                int number = Integer.parseInt(value.trim());
                if (number < 1) {
                    throw new IllegalArgumentException("must be at least 1, or unlimited");
                }
                yield number;
            }
            case "ordering" -> Ordering.valueOf(value.trim().toUpperCase(Locale.ROOT).replace('-', '_'));
            case "batch-deadline", "poll-interval" -> duration(value);
            case "keep-last-output" -> parseBoolean(value);
            case "last-output-retention" -> TopicSettings.checkLastOutputRetention(Retention.parse(value));
            case "retry.max-attempts" -> value.trim().equalsIgnoreCase("forever") ? retry.forever() : retry.attempts(Integer.parseInt(value.trim()));
            case "retry.give-up-after" -> Set.of("never", "forever").contains(value.trim().toLowerCase(Locale.ROOT))
                ? retry.forever() : retry.giveUpAfter(duration(value));
            case "retry.first-backoff" -> {
                Duration first = duration(value);
                yield retry.withBackoff(first, retry.max().compareTo(first) < 0 ? first : retry.max());
            }
            case "retry.max-backoff" -> {
                Duration max = duration(value);
                yield retry.withBackoff(retry.initial().compareTo(max) > 0 ? max : retry.initial(), max);
            }
            default -> {
                Outcome outcome = key.startsWith("retain.") ? outcome(key.substring("retain.".length())) : null;
                if (outcome != null) {
                    yield TopicSettings.checkRetention(outcome, Retention.parse(value));
                }
                throw new IllegalArgumentException("unknown setting; known: batch-size, concurrency, ordering, max-active-per-group, batch-deadline, "
                    + "poll-interval, keep-last-output, last-output-retention, ephemeral, retry.max-attempts, retry.give-up-after, retry.first-backoff, retry.max-backoff, retain.<outcome>");
            }
        };
    }

    private static boolean parseBoolean(String value) {
        String trimmed = value.trim().toLowerCase(Locale.ROOT);
        if (trimmed.equals("true")) {
            return true;
        }
        if (trimmed.equals("false")) {
            return false;
        }
        throw new IllegalArgumentException("expected true or false, not '" + value + "'");
    }

    private static @Nullable Outcome outcome(String label) {
        for (Outcome outcome : Outcome.values()) {
            if (outcome.label().equals(label)) {
                return outcome;
            }
        }
        return null;
    }

    /** Parses as {@link SettingKey#duration} does, so the engine's settings and the extensions' take one syntax. */
    private static final SettingKey<Duration> DURATION = SettingKey.duration("pgtasks.duration", Duration.ZERO);

    static Duration duration(String text) {
        return DURATION.parse(text);
    }

    private static String describe(Object value) {
        return switch (value) {
            case Retry retry -> retry.describe();
            default -> String.valueOf(value);
        };
    }
}
