package io.github.khopland.pgtasks.spring;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import io.github.khopland.pgtasks.SchemaMode;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * The {@code pgtasks.*} settings. Topics and their defaults are code, in
 * {@link io.github.khopland.pgtasks.engine.TaskConfigurer} and {@link io.github.khopland.pgtasks.engine.TaskGlobals}
 * beans; these properties hold only what differs per environment.
 *
 * <pre>
 * pgtasks:
 *   topics:
 *     assessment: { concurrency: 16, retry.give-up-after: 2d }
 *   processing:
 *     exclude: [assessment]       # another deployment runs it
 * </pre>
 *
 * A topic that no configurer defines, or an unknown setting, fails startup.
 */
@ConfigurationProperties("pgtasks")
public final class TaskProperties {

    /** Where tasks live; see {@code pgtasks.store}. */
    public enum Store {
        /** In the application's Postgres, through its DataSource. */
        POSTGRES,
        /** In memory, for local runs and tests. */
        MEMORY
    }

    /** How finished task history is stored in Postgres; see {@code pgtasks.history.mode}. */
    public enum HistoryMode {
        /** Plain unpartitioned {@code pgtasks.task} table, cleaned by batched retention deletes. */
        UNPARTITIONED,
        /** Opt-in {@code PARTITION BY RANGE (completed_at)} history with automated pre-creation and O(1) drops. */
        PARTITIONED
    }

    /** Postgres finished-task history layout settings under {@code pgtasks.history.*}. */
    public static final class History {

        private final HistoryMode mode;
        private final @Nullable Duration partitionDuration;
        private final @Nullable Integer partitionsAhead;
        private final @Nullable Boolean evacuateToArchive;
        private final List<String> archiveTopics;

        @ConstructorBinding
        History(
            @DefaultValue("unpartitioned") HistoryMode mode,
            @Nullable Duration partitionDuration,
            @Nullable Integer partitionsAhead,
            @Nullable Boolean evacuateToArchive,
            @Nullable List<String> archiveTopics
        ) {
            this.mode = Objects.requireNonNull(mode, "mode");
            this.partitionDuration = partitionDuration;
            this.partitionsAhead = partitionsAhead;
            this.evacuateToArchive = evacuateToArchive;
            this.archiveTopics = archiveTopics == null ? List.of() : List.copyOf(archiveTopics);
        }

        /** Default unpartitioned history layout. */
        public static History defaults() {
            return new History(HistoryMode.UNPARTITIONED, null, null, null, List.of());
        }

        /** Storage mode for {@code pgtasks.task}. */
        public HistoryMode mode() {
            return mode;
        }

        /** Span of each partition when {@link #mode()} is {@link HistoryMode#PARTITIONED}, or null for the store default (1 day). */
        public @Nullable Duration partitionDuration() {
            return partitionDuration;
        }

        /** Upcoming partitions kept pre-created ahead of now, or null for the store default (7). */
        public @Nullable Integer partitionsAhead() {
            return partitionsAhead;
        }

        /** Whether forever/archive rows are evacuated to {@code task_archive} before partition drop, or null for the store default (true). */
        public @Nullable Boolean evacuateToArchive() {
            return evacuateToArchive;
        }

        /** Topic names whose finished rows are evacuated to {@code task_archive} before their partition is dropped. */
        public List<String> archiveTopics() {
            return archiveTopics;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof History that
                && mode == that.mode
                && Objects.equals(partitionDuration, that.partitionDuration)
                && Objects.equals(partitionsAhead, that.partitionsAhead)
                && Objects.equals(evacuateToArchive, that.evacuateToArchive)
                && archiveTopics.equals(that.archiveTopics);
        }

        @Override
        public int hashCode() {
            return Objects.hash(mode, partitionDuration, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        @Override
        public String toString() {
            return "History[mode=" + mode + ", partitionDuration=" + partitionDuration + ", partitionsAhead=" + partitionsAhead
                + ", evacuateToArchive=" + evacuateToArchive + ", archiveTopics=" + archiveTopics + "]";
        }
    }

    /**
     * Which of the registered topics this node processes, under {@code pgtasks.processing.*}: for
     * one application deployed several times over, each deployment processing its own share. Not
     * under {@code pgtasks.topics}, whose keys are topic names: a topic may be called include.
     */
    public static final class Processing {

        /**
         * Processes only these of the registered topics, each a topic name or a pattern in which *
         * stands for any characters, such as reports.*; empty for every topic. The others stay
         * registered and take pushes, and other deployments process them. One that matches no
         * topic fails startup.
         */
        private final List<String> include;

        /**
         * Doesn't process these of the registered topics, by name or pattern as in include; wins
         * over include. They stay registered and take pushes, and other deployments process them.
         * One that matches no topic fails startup.
         */
        private final List<String> exclude;

        @ConstructorBinding
        Processing(@Nullable List<String> include, @Nullable List<String> exclude) {
            this.include = include == null ? List.of() : List.copyOf(include);
            this.exclude = exclude == null ? List.of() : List.copyOf(exclude);
        }

        /** Every registered topic. */
        public static Processing defaults() {
            return new Processing(List.of(), List.of());
        }

        /**
         * Processes only these topics, by name or pattern with {@code *} (such as reports.*); empty
         * for every registered topic. The others stay registered and take pushes.
         */
        public List<String> include() {
            return include;
        }

        /** Doesn't process these topics, by name or pattern; wins over {@link #include()}. */
        public List<String> exclude() {
            return exclude;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Processing that && include.equals(that.include) && exclude.equals(that.exclude);
        }

        @Override
        public int hashCode() {
            return Objects.hash(include, exclude);
        }

        @Override
        public String toString() {
            return "Processing[include=" + include + ", exclude=" + exclude + "]";
        }
    }

    /**
     * False for a node that only pushes tasks: it applies the schema and registers its configured
     * topics, so its pushes work whichever node starts first, but it processes nothing, runs no
     * housekeeping and listens for no notifications. Other nodes, with it true, run the topics.
     */
    private final boolean enabled;

    /**
     * Where tasks live: postgres (the default, through the application's DataSource) or memory,
     * for local runs and tests. Memory is never chosen on its own: without a DataSource, startup
     * fails.
     */
    private final Store store;

    /**
     * How the Postgres store treats the pgtasks schema at startup: migrate (the built-in runner),
     * validate (Flyway, Liquibase or a DBA pipeline applies it) or none, which leaves it to the
     * application.
     */
    private final SchemaMode schemaMode;

    /**
     * The Postgres schema the tasks live in, pgtasks by default: a plain lowercase identifier.
     * Applications sharing a database each need their own. With Flyway or Liquibase, pass the same
     * name to them (docs/operations.md).
     */
    private final String schema;

    /**
     * This node's name in pgtasks.node, shown by the endpoint and the dashboard; by default the
     * application name (or pgtasks if unset), followed by @ and the host. The host is HOSTNAME
     * (the pod's name in Kubernetes) or the machine's name; if host lookup fails, it is
     * unknown-host.
     */
    private final @Nullable String node;

    /**
     * How often this node records that it is alive, 15 s by default; over what a TaskGlobals bean
     * sets.
     */
    private final @Nullable Duration heartbeat;

    /**
     * How long a node may stay silent before another node requeues its tasks, 10 minutes by
     * default: what a node that dies without stopping (kill -9) costs. Several heartbeats long, so
     * a short pause or a slow database isn't taken for a dead node.
     */
    private final @Nullable Duration nodeExpiry;

    /** Wake workers through LISTEN/NOTIFY; off relies on polling alone. */
    private final boolean notifications;

    /**
     * How long running batches may finish when the application stops; what is left is handed back
     * without counting the attempt. 20 s, so the stop, cancellation included, fits in Kubernetes'
     * default grace period of 30 s; keep it about 10 s below the platform's.
     */
    private final Duration shutdownTimeout;

    /**
     * Per topic: concurrency, batch-size, ordering, max-active-per-group (a number or unlimited), poll-interval, batch-deadline,
     * keep-last-output, last-output-retention, ephemeral, retry.max-attempts (a number or forever),
     * retry.give-up-after (such as 7d, or never), retry.first-backoff, retry.max-backoff, and
     * retention by outcome.
     */
    private final Map<String, Map<String, String>> topics;

    /** Adds a TaskTester bean, which records every push, for tests. */
    private final boolean testing;

    /**
     * The application's version, recorded with this node in pgtasks.node; by default the build's,
     * from BuildProperties (the build-info goal of the Spring Boot Maven or Gradle plugin).
     */
    private final @Nullable String version;

    /**
     * MDC keys that follow the work, such as a correlation id: each one the MDC has when a task is
     * pushed is stored as a header of the same name, and is in the MDC again while a handler works
     * on the task, so downstream pushes carry it too (TaskObserver.mdc).
     */
    private final List<String> mdcHeaders;

    /**
     * The extensions' engine-wide settings by name, such as recurring.interval: 5s; an
     * extension's per-topic settings go under topics, like the engine's own. One no installed
     * extension declares fails startup.
     */
    private final Map<String, String> extensions;

    /** Postgres finished-task history layout settings under {@code pgtasks.history.*}. */
    private final History history;

    /** Maximum encoded payload length in characters allowed on any push, coalesce, or merge; null or 0 for unlimited. */
    private final @Nullable Integer maxPayloadLength;

    /**
     * Which registered topics this node processes: processing.include (only these) and
     * processing.exclude (not these), each a list of topic names or patterns with *, such as
     * reports.*; exclude wins. A name that matches no topic fails startup. The topics left out
     * stay registered and take pushes; this node claims none of their tasks and isn't woken for
     * them, and still runs housekeeping. Both empty: every topic.
     */
    private final Processing processing;

    @ConstructorBinding
    TaskProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("postgres") Store store,
        @DefaultValue("migrate") SchemaMode schemaMode,
        @DefaultValue("pgtasks") String schema,
        @Nullable String node,
        @Nullable Duration heartbeat,
        @Nullable Duration nodeExpiry,
        @DefaultValue("true") boolean notifications,
        @DefaultValue("20s") Duration shutdownTimeout,
        @Nullable Map<String, Map<String, String>> topics,
        @DefaultValue("false") boolean testing,
        @Nullable String version,
        @Nullable List<String> mdcHeaders,
        @Nullable Map<String, String> extensions,
        @Nullable History history,
        @Nullable Integer maxPayloadLength,
        @Nullable Processing processing
    ) {
        this.enabled = enabled;
        this.store = Objects.requireNonNull(store, "store");
        this.schemaMode = Objects.requireNonNull(schemaMode, "schemaMode");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.node = node;
        this.heartbeat = heartbeat;
        this.nodeExpiry = nodeExpiry;
        this.notifications = notifications;
        this.shutdownTimeout = Objects.requireNonNull(shutdownTimeout, "shutdownTimeout");
        this.topics = topics == null ? Map.of() : topics;
        this.testing = testing;
        this.version = version;
        this.mdcHeaders = mdcHeaders == null ? List.of() : List.copyOf(mdcHeaders);
        this.extensions = extensions == null ? Map.of() : Map.copyOf(extensions);
        this.history = history == null ? History.defaults() : history;
        this.maxPayloadLength = maxPayloadLength;
        this.processing = processing == null ? Processing.defaults() : processing;
    }

    /** Whether this node processes topics, runs housekeeping, and listens for notifications. */
    public boolean enabled() {
        return enabled;
    }

    /** Where tasks live: {@link Store#POSTGRES} or {@link Store#MEMORY}. */
    public Store store() {
        return store;
    }

    /** How the Postgres store treats the pgtasks schema at startup. */
    public SchemaMode schemaMode() {
        return schemaMode;
    }

    /** The Postgres schema the tasks live in. */
    public String schema() {
        return schema;
    }

    /** This node's configured name, or null for the default. */
    public @Nullable String node() {
        return node;
    }

    /** This node's configured heartbeat interval, or null for the default. */
    public @Nullable Duration heartbeat() {
        return heartbeat;
    }

    /** This node's configured expiry duration, or null for the default. */
    public @Nullable Duration nodeExpiry() {
        return nodeExpiry;
    }

    /** Whether workers are woken through LISTEN/NOTIFY. */
    public boolean notifications() {
        return notifications;
    }

    /** How long running batches may finish when the application stops. */
    public Duration shutdownTimeout() {
        return shutdownTimeout;
    }

    /** Per-topic setting overrides. */
    public Map<String, Map<String, String>> topics() {
        return topics;
    }

    /** Whether a {@code TaskTester} bean is registered for tests. */
    public boolean testing() {
        return testing;
    }

    /** The configured application version, or null for the default. */
    public @Nullable String version() {
        return version;
    }

    /** MDC keys propagated as task headers. */
    public List<String> mdcHeaders() {
        return mdcHeaders;
    }

    /** Engine-wide extension setting overrides. */
    public Map<String, String> extensions() {
        return extensions;
    }

    /** Postgres finished-task history layout settings. */
    public History history() {
        return history;
    }

    /** Maximum encoded payload length in characters, or null for the engine default (unlimited). */
    public @Nullable Integer maxPayloadLength() {
        return maxPayloadLength;
    }

    /** Which registered topics this node processes. */
    public Processing processing() {
        return processing;
    }

    /** As the engine builder takes them: {@code topics.<topic>.<setting>} and {@code extensions.<setting>}. */
    public Map<String, String> overrides() {
        Map<String, String> overrides = new TreeMap<>();
        topics.forEach((topic, settings) -> settings.forEach((key, value) -> overrides.put("topics." + topic + "." + key, value)));
        extensions.forEach((key, value) -> overrides.put("extensions." + key, value));
        return overrides;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskProperties that
            && enabled == that.enabled
            && store == that.store
            && schemaMode == that.schemaMode
            && schema.equals(that.schema)
            && Objects.equals(node, that.node)
            && Objects.equals(heartbeat, that.heartbeat)
            && Objects.equals(nodeExpiry, that.nodeExpiry)
            && notifications == that.notifications
            && shutdownTimeout.equals(that.shutdownTimeout)
            && topics.equals(that.topics)
            && testing == that.testing
            && Objects.equals(version, that.version)
            && mdcHeaders.equals(that.mdcHeaders)
            && extensions.equals(that.extensions)
            && history.equals(that.history)
            && Objects.equals(maxPayloadLength, that.maxPayloadLength)
            && processing.equals(that.processing);
    }

    @Override
    public int hashCode() {
        return Objects.hash(enabled, store, schemaMode, schema, node, heartbeat, nodeExpiry, notifications,
            shutdownTimeout, topics, testing, version, mdcHeaders, extensions, history, maxPayloadLength, processing);
    }

    @Override
    public String toString() {
        return "TaskProperties[enabled=" + enabled + ", store=" + store + ", schemaMode=" + schemaMode + ", schema=" + schema
            + ", node=" + node + ", heartbeat=" + heartbeat + ", nodeExpiry=" + nodeExpiry + ", notifications=" + notifications
            + ", shutdownTimeout=" + shutdownTimeout + ", topics=" + topics + ", testing=" + testing + ", version=" + version
            + ", mdcHeaders=" + mdcHeaders + ", extensions=" + extensions + ", history=" + history
            + ", maxPayloadLength=" + maxPayloadLength + ", processing=" + processing + "]";
    }
}
