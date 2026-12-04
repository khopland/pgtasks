package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.Period;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Opt-in {@code PARTITION BY RANGE (id)} layout for {@code pgtasks.task}, with automated partition
 * pre-creation, safe retention-aware drops via {@code DETACH PARTITION CONCURRENTLY}, and optional
 * evacuation of archived topics or {@code retainForever} outcomes into {@code pgtasks.task_archive}.
 *
 * <p>The default pgtasks schema keeps {@code pgtasks.task} as a plain unpartitioned table so
 * applications need no DDL privileges at runtime. For extreme-volume deployments (100M+ rows)
 * where row-by-row retention deletes generate heavy WAL and autovacuum pressure, provision a fresh
 * schema with {@link #install(DataSource, Options)} instead of {@link TaskSchema#migrate(DataSource)}:
 *
 * <ul>
 *   <li>{@code pgtasks.task} is partitioned by {@code RANGE (id)}, preserving the single-column
 *       primary key {@code (id)} so every query in {@link PostgresTaskStore}, {@code task_view},
 *       and {@link LegacyImport} works unchanged with partition pruning on {@code id}.</li>
 *   <li>{@code pgtasks.queue} omits the foreign key {@code REFERENCES task(id)} so Postgres 17+
 *       can run {@code ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY} without blocking or
 *       failing; {@link #maintain} explicitly verifies that no queued or dead-lettered row exists
 *       in the partition's id range before detaching and again before dropping.</li>
 *   <li>{@code pgtasks.schema_history} is seeded with the shipped schema scripts so
 *       {@link PostgresTaskStore} runs seamlessly in both {@link io.github.khopland.pgtasks.SchemaMode#VALIDATE}
 *       and {@link io.github.khopland.pgtasks.SchemaMode#MIGRATE}.</li>
 * </ul>
 *
 * <p>To automate maintenance inside a {@code TaskEngine}, register a leader job extension:
 * <pre>{@code
 * Extension.of("partitioned-history", context ->
 *     context.job(HousekeepingJob.leader("partition-maintenance", Duration.ofMinutes(5),
 *         () -> PartitionedHistory.maintain(dataSource,
 *             PartitionedHistory.MaintenanceOptions.defaults(), context.clock().instant()))));
 * }</pre>
 */
public final class PartitionedHistory {

    private static final Logger LOGGER = LoggerFactory.getLogger(PartitionedHistory.class);

    /** Default number of task ids per range partition: 5,000,000 rows per child table. */
    public static final long DEFAULT_PARTITION_STRIDE = 5_000_000L;

    /** Default number of partitions kept pre-created ahead of the partition holding {@code task_id_seq}. */
    public static final int DEFAULT_PARTITIONS_AHEAD = 2;

    /** Bounded wait for metadata locks during partition DDL. */
    private static final Duration LOCK_TIMEOUT = Duration.ofSeconds(5);

    /** Postgres' {@code pg_get_expr(relpartbound, oid)} format for bigint range bounds. */
    private static final Pattern RANGE_BOUND = Pattern.compile(
        "FOR VALUES FROM \\('(-?\\d+)'\\) TO \\('(-?\\d+)'\\)");

    /**
     * Partitioned equivalent of {@code V001__tasks_schema.sql}: identical columns, types,
     * constraints and indexes, except {@code task} is {@code PARTITION BY RANGE (id)} (storage
     * parameters live on each child partition) and {@code queue.task_id} omits the foreign key to
     * {@code task(id)} so {@code DETACH PARTITION CONCURRENTLY} is permitted on Postgres 17+.
     */
    private static final String PARTITIONED_V001 = """
        CREATE SCHEMA IF NOT EXISTS ${pgtasks_schema};

        CREATE TYPE ${pgtasks_schema}.queue_state AS ENUM ('scheduled', 'retrying', 'ready', 'active', 'suspended', 'dead_letter');
        CREATE TYPE ${pgtasks_schema}.task_outcome AS ENUM ('succeeded', 'filtered', 'failed', 'redundant', 'recreated');

        CREATE TABLE ${pgtasks_schema}.meta (
            singleton        boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            version          integer NOT NULL CHECK (version > 0),
            compatible_from  integer NOT NULL CHECK (compatible_from BETWEEN 1 AND version),
            updated_at       timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE ${pgtasks_schema}.topic (
            id          integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            name        text NOT NULL UNIQUE CHECK (length(name) BETWEEN 1 AND 200),
            retention   jsonb CHECK (jsonb_typeof(retention) = 'object'),
            created_at  timestamptz NOT NULL DEFAULT now()
        );

        CREATE TABLE ${pgtasks_schema}.node (
            id            integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            name          text NOT NULL,
            version       text,
            started_at    timestamptz NOT NULL DEFAULT now(),
            heartbeat_at  timestamptz NOT NULL DEFAULT now(),
            expiry        interval CHECK (expiry > interval '0')
        );
        CREATE INDEX node_heartbeat_idx ON ${pgtasks_schema}.node (heartbeat_at);

        CREATE SEQUENCE ${pgtasks_schema}.task_id_seq AS bigint;

        CREATE TABLE ${pgtasks_schema}.task (
            id                bigint PRIMARY KEY DEFAULT nextval('${pgtasks_schema}.task_id_seq'),
            topic_id          integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id),
            identifier        text NOT NULL,
            reference         text,
            payload           text,
            payload_type      text,
            parent_id         bigint,
            root_id           bigint,
            headers           jsonb,
            created_at        timestamptz NOT NULL DEFAULT now(),
            outcome           ${pgtasks_schema}.task_outcome,
            previous_outcome  ${pgtasks_schema}.task_outcome,
            output            text,
            error             jsonb,
            attempts          integer NOT NULL DEFAULT 0,
            completed_at      timestamptz,
            CHECK ((outcome IS NULL) = (completed_at IS NULL))
        ) PARTITION BY RANGE (id);
        CREATE INDEX task_identifier_idx ON ${pgtasks_schema}.task (topic_id, identifier, id);
        CREATE INDEX task_reference_idx ON ${pgtasks_schema}.task (reference) WHERE reference IS NOT NULL;
        CREATE INDEX task_root_idx ON ${pgtasks_schema}.task (root_id) WHERE root_id IS NOT NULL;
        CREATE INDEX task_created_brin ON ${pgtasks_schema}.task USING brin (created_at);
        CREATE INDEX task_completed_idx ON ${pgtasks_schema}.task (topic_id, outcome, completed_at);

        CREATE TABLE ${pgtasks_schema}.queue (
            task_id          bigint PRIMARY KEY,
            topic_id         integer NOT NULL,
            identifier       text NOT NULL,
            state            ${pgtasks_schema}.queue_state NOT NULL,
            priority         integer NOT NULL DEFAULT 0,
            run_at           timestamptz,
            attempt          integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
            node_id          integer REFERENCES ${pgtasks_schema}.node (id),
            claimed_at       timestamptz,
            dedup_key        text,
            failures         integer NOT NULL DEFAULT 0,
            first_failed_at  timestamptz,
            expiries         integer NOT NULL DEFAULT 0,
            CHECK ((state = 'active') = (node_id IS NOT NULL)),
            CHECK ((state IN ('scheduled', 'retrying')) = (run_at IS NOT NULL))
        ) WITH (
            fillfactor = 80,
            autovacuum_vacuum_scale_factor = 0.01,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.02,
            autovacuum_analyze_threshold = 500
        );
        CREATE INDEX queue_ready_idx ON ${pgtasks_schema}.queue (topic_id, priority DESC, task_id) WHERE state = 'ready';
        CREATE INDEX queue_identifier_idx ON ${pgtasks_schema}.queue (topic_id, identifier, task_id);
        CREATE INDEX queue_due_idx ON ${pgtasks_schema}.queue (run_at) WHERE state IN ('scheduled', 'retrying');
        CREATE INDEX queue_active_idx ON ${pgtasks_schema}.queue (node_id) WHERE state = 'active';
        CREATE INDEX queue_failing_idx ON ${pgtasks_schema}.queue (topic_id, first_failed_at) WHERE failures > 0;
        CREATE INDEX queue_dead_letter_idx ON ${pgtasks_schema}.queue (topic_id, task_id) WHERE state = 'dead_letter';
        CREATE UNIQUE INDEX queue_dedup_idx ON ${pgtasks_schema}.queue (topic_id, dedup_key) WHERE dedup_key IS NOT NULL;

        CREATE TABLE ${pgtasks_schema}.topic_count (
            topic_id           integer PRIMARY KEY REFERENCES ${pgtasks_schema}.topic (id),
            taken_at           timestamptz NOT NULL,
            scheduled          bigint NOT NULL,
            retrying           bigint NOT NULL,
            ready              bigint NOT NULL,
            active             bigint NOT NULL,
            suspended          bigint NOT NULL,
            dead_letters       bigint NOT NULL,
            due                bigint NOT NULL,
            next_run_at        timestamptz,
            oldest_ready_at    timestamptz,
            failing            bigint NOT NULL DEFAULT 0,
            oldest_failing_at  timestamptz
        );

        CREATE TABLE ${pgtasks_schema}.lease (
            name         text PRIMARY KEY,
            node_id      integer NOT NULL REFERENCES ${pgtasks_schema}.node (id) ON DELETE CASCADE,
            acquired_at  timestamptz NOT NULL,
            expires_at   timestamptz NOT NULL
        );

        INSERT INTO ${pgtasks_schema}.meta (singleton, version, compatible_from) VALUES (true, 1, 1)
        ON CONFLICT (singleton) DO UPDATE SET version = excluded.version, compatible_from = excluded.compatible_from, updated_at = now();
        """;

    private static final String ARCHIVE_DDL = """
        CREATE TABLE IF NOT EXISTS ${pgtasks_schema}.task_archive (
            id                bigint PRIMARY KEY,
            topic_id          integer NOT NULL,
            topic_name        text NOT NULL,
            identifier        text NOT NULL,
            reference         text,
            payload           text,
            payload_type      text,
            parent_id         bigint,
            root_id           bigint,
            headers           jsonb,
            created_at        timestamptz NOT NULL,
            outcome           ${pgtasks_schema}.task_outcome,
            previous_outcome  ${pgtasks_schema}.task_outcome,
            output            text,
            error             jsonb,
            attempts          integer NOT NULL DEFAULT 0,
            completed_at      timestamptz,
            archived_at       timestamptz NOT NULL DEFAULT now()
        );
        CREATE INDEX IF NOT EXISTS task_archive_identifier_idx ON ${pgtasks_schema}.task_archive (topic_id, identifier, created_at);
        CREATE INDEX IF NOT EXISTS task_archive_created_brin ON ${pgtasks_schema}.task_archive USING brin (created_at);
        CREATE INDEX IF NOT EXISTS task_archive_reference_idx ON ${pgtasks_schema}.task_archive (reference) WHERE reference IS NOT NULL;
        """;

    private PartitionedHistory() {
    }

    /** Settings for {@link #install(DataSource, Options)}. Start from {@link #defaults()} and refine with the {@code with*} methods. */
    public static final class Options {

        private final String schema;
        private final long partitionStride;
        private final int initialPartitions;
        private final boolean createArchiveTable;

        private Options(String schema, long partitionStride, int initialPartitions, boolean createArchiveTable) {
            TaskSchema.validName(schema);
            if (partitionStride < 1) {
                throw new IllegalArgumentException("partitionStride must be at least 1, was " + partitionStride);
            }
            if (initialPartitions < 1) {
                throw new IllegalArgumentException("initialPartitions must be at least 1, was " + initialPartitions);
            }
            this.schema = schema;
            this.partitionStride = partitionStride;
            this.initialPartitions = initialPartitions;
            this.createArchiveTable = createArchiveTable;
        }

        /** Default schema ({@code pgtasks}), stride 5,000,000, 3 initial partitions, and {@code task_archive} created. */
        public static Options defaults() {
            return new Options(TaskSchema.DEFAULT_SCHEMA, DEFAULT_PARTITION_STRIDE, DEFAULT_PARTITIONS_AHEAD + 1, true);
        }

        /** The pgtasks schema name, {@value TaskSchema#DEFAULT_SCHEMA} by default. */
        public String schema() {
            return schema;
        }

        /** Number of task ids per range partition, {@value PartitionedHistory#DEFAULT_PARTITION_STRIDE} by default. */
        public long partitionStride() {
            return partitionStride;
        }

        /** Number of initial partitions to create ({@code task_p_0}..), 3 by default. */
        public int initialPartitions() {
            return initialPartitions;
        }

        /** Whether to create {@code <schema>.task_archive} for row-level evacuation. */
        public boolean createArchiveTable() {
            return createArchiveTable;
        }

        /** The schema to install into. */
        public Options withSchema(String schema) {
            return new Options(schema, partitionStride, initialPartitions, createArchiveTable);
        }

        /** Number of task ids in each range partition. */
        public Options withPartitionStride(long partitionStride) {
            return new Options(schema, partitionStride, initialPartitions, createArchiveTable);
        }

        /** Number of initial partitions to create immediately during installation. */
        public Options withInitialPartitions(int initialPartitions) {
            return new Options(schema, partitionStride, initialPartitions, createArchiveTable);
        }

        /** Whether to create {@code <schema>.task_archive} during installation. */
        public Options withCreateArchiveTable(boolean createArchiveTable) {
            return new Options(schema, partitionStride, initialPartitions, createArchiveTable);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Options that
                && schema.equals(that.schema)
                && partitionStride == that.partitionStride
                && initialPartitions == that.initialPartitions
                && createArchiveTable == that.createArchiveTable;
        }

        @Override
        public int hashCode() {
            return Objects.hash(schema, partitionStride, initialPartitions, createArchiveTable);
        }

        @Override
        public String toString() {
            return "Options[schema=" + schema + ", partitionStride=" + partitionStride
                + ", initialPartitions=" + initialPartitions + ", createArchiveTable=" + createArchiveTable + "]";
        }
    }

    /** Settings for {@link #maintain(DataSource, MaintenanceOptions)}. Start from {@link #defaults()} and refine with the {@code with*} methods. */
    public static final class MaintenanceOptions {

        private final String schema;
        private final long partitionStride;
        private final int partitionsAhead;
        private final boolean evacuateToArchive;
        private final Set<String> archiveTopics;

        private MaintenanceOptions(String schema, long partitionStride, int partitionsAhead,
                                   boolean evacuateToArchive, Set<String> archiveTopics) {
            TaskSchema.validName(schema);
            if (partitionStride < 1) {
                throw new IllegalArgumentException("partitionStride must be at least 1, was " + partitionStride);
            }
            if (partitionsAhead < 1) {
                throw new IllegalArgumentException("partitionsAhead must be at least 1, was " + partitionsAhead);
            }
            this.schema = schema;
            this.partitionStride = partitionStride;
            this.partitionsAhead = partitionsAhead;
            this.evacuateToArchive = evacuateToArchive;
            this.archiveTopics = Set.copyOf(Objects.requireNonNull(archiveTopics, "archiveTopics"));
        }

        /** Default schema ({@code pgtasks}), stride 5,000,000, 2 partitions ahead, evacuation enabled, no extra archive topics. */
        public static MaintenanceOptions defaults() {
            return new MaintenanceOptions(TaskSchema.DEFAULT_SCHEMA, DEFAULT_PARTITION_STRIDE, DEFAULT_PARTITIONS_AHEAD, true, Set.of());
        }

        /** The pgtasks schema name, {@value TaskSchema#DEFAULT_SCHEMA} by default. */
        public String schema() {
            return schema;
        }

        /** Number of task ids per newly created partition, {@value PartitionedHistory#DEFAULT_PARTITION_STRIDE} by default. */
        public long partitionStride() {
            return partitionStride;
        }

        /** Minimum number of partitions kept pre-created ahead of the active partition, {@value PartitionedHistory#DEFAULT_PARTITIONS_AHEAD} by default. */
        public int partitionsAhead() {
            return partitionsAhead;
        }

        /** Whether to copy rows from {@code archiveTopics} and {@code retainForever} outcomes into {@code task_archive} before dropping. */
        public boolean evacuateToArchive() {
            return evacuateToArchive;
        }

        /** Topic names whose finished rows are always copied to {@code task_archive} before their partition is dropped. */
        public Set<String> archiveTopics() {
            return archiveTopics;
        }

        /** The schema to maintain. */
        public MaintenanceOptions withSchema(String schema) {
            return new MaintenanceOptions(schema, partitionStride, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        /** Number of task ids in each newly pre-created partition. */
        public MaintenanceOptions withPartitionStride(long partitionStride) {
            return new MaintenanceOptions(schema, partitionStride, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        /** Minimum number of partitions pre-created ahead of the partition holding {@code task_id_seq}. */
        public MaintenanceOptions withPartitionsAhead(int partitionsAhead) {
            return new MaintenanceOptions(schema, partitionStride, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        /**
         * Whether to evacuate {@code retainForever} outcomes (such as {@code FAILED}) and configured
         * {@code archiveTopics} to {@code task_archive} before dropping a closed partition. When
         * {@code false}, any closed partition containing such rows is refused and skipped rather
         * than dropped.
         */
        public MaintenanceOptions withEvacuateToArchive(boolean evacuateToArchive) {
            return new MaintenanceOptions(schema, partitionStride, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        /** Topic names whose rows are evacuated to {@code task_archive} before their partition is dropped. */
        public MaintenanceOptions withArchiveTopics(Set<String> archiveTopics) {
            return new MaintenanceOptions(schema, partitionStride, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        /** Convenience overload for {@link #withArchiveTopics(Set)}. */
        public MaintenanceOptions withArchiveTopics(String... archiveTopics) {
            return withArchiveTopics(Set.of(archiveTopics));
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof MaintenanceOptions that
                && schema.equals(that.schema)
                && partitionStride == that.partitionStride
                && partitionsAhead == that.partitionsAhead
                && evacuateToArchive == that.evacuateToArchive
                && archiveTopics.equals(that.archiveTopics);
        }

        @Override
        public int hashCode() {
            return Objects.hash(schema, partitionStride, partitionsAhead, evacuateToArchive, archiveTopics);
        }

        @Override
        public String toString() {
            return "MaintenanceOptions[schema=" + schema + ", partitionStride=" + partitionStride
                + ", partitionsAhead=" + partitionsAhead + ", evacuateToArchive=" + evacuateToArchive
                + ", archiveTopics=" + archiveTopics + "]";
        }
    }

    /**
     * One range partition attached to {@code <schema>.task}, covering {@code [lowerBound, upperBound)}.
     *
     * @param name       the child table's unqualified name, such as {@code task_p_0}
     * @param lowerBound inclusive lower bound on {@code task.id}
     * @param upperBound exclusive upper bound on {@code task.id}
     */
    public record Partition(String name, long lowerBound, long upperBound) {
    }

    /**
     * Outcome of one {@link #maintain} run.
     *
     * @param created           number of upcoming partitions created
     * @param dropped           number of closed partitions detached and dropped
     * @param archivedRows      number of rows copied into {@code task_archive} before dropping
     * @param skippedPartitions closed partitions left attached because of queued rows, unexpired tasks,
     *                          or {@code retainForever} rows with evacuation disabled
     */
    public record MaintenanceReport(int created, int dropped, long archivedRows, List<String> skippedPartitions) {

        static final MaintenanceReport EMPTY = new MaintenanceReport(0, 0, 0L, List.of());

        public MaintenanceReport {
            skippedPartitions = List.copyOf(Objects.requireNonNull(skippedPartitions, "skippedPartitions"));
        }
    }

    /** Internal metadata about an attached partition, including detach-pending state. */
    private record ChildPartition(String name, @Nullable Long lowerBound, @Nullable Long upperBound, boolean detachPending) {

        boolean hasNumericBounds() {
            return lowerBound != null && upperBound != null;
        }
    }

    /** Parsed retention policy for one topic. */
    private record TopicRetention(int id, String name, Map<String, Instant> finiteCutoffs) {
    }

    /** A (topic, outcome) pair selected for evacuation from a partition. */
    private record EvacuateTarget(int topicId, String topicName, String outcome) {
    }

    // --- Provisioning --------------------------------------------------------------------------

    /** Installs the partitioned schema into {@value TaskSchema#DEFAULT_SCHEMA} with {@link Options#defaults()}. */
    public static TaskSchema.Status install(DataSource dataSource) throws SQLException {
        return install(dataSource, Options.defaults());
    }

    /**
     * Installs the partitioned pgtasks schema on a fresh schema (idempotent if already installed as
     * partitioned; refuses to run if {@code <schema>.task} already exists as an unpartitioned table).
     */
    public static TaskSchema.Status install(DataSource dataSource, Options options) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(options, "options");
        try (Connection connection = dataSource.getConnection()) {
            return install(connection, options);
        }
    }

    /**
     * Installs the partitioned pgtasks schema on the given connection. When {@code connection} is in
     * auto-commit mode, installation takes a session advisory lock and delegates {@code V002+} and
     * {@code R__*} migrations to the built-in runner. When the caller already opened a transaction
     * ({@code autoCommit == false}), every statement runs inside that transaction without committing.
     */
    public static TaskSchema.Status install(Connection connection, Options options) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(options, "options");
        String schema = options.schema();
        TaskSchema.refuseOldServer(connection);
        TaskSchema.refuseKeyword(connection, schema);

        boolean autoCommit = connection.getAutoCommit();
        if (autoCommit) {
            return installAutoCommit(connection, options);
        }
        return installInTransaction(connection, options);
    }

    private static TaskSchema.Status installAutoCommit(Connection connection, Options options) throws SQLException {
        String schema = options.schema();
        execute(connection, "SELECT pg_advisory_lock(hashtextextended('" + schema + ".partitioned_history_install', 0))");
        try {
            String kind = taskRelkind(connection, schema);
            if ("r".equals(kind)) {
                throw unpartitionedError(schema);
            }
            if (kind == null) {
                connection.setAutoCommit(false);
                try {
                    applyPartitionedBase(connection, options);
                    connection.commit();
                } catch (SQLException | RuntimeException e) {
                    connection.rollback();
                    throw e;
                } finally {
                    connection.setAutoCommit(true);
                }
            } else {
                // Already partitioned: ensure initial partition count is met.
                connection.setAutoCommit(false);
                try {
                    ensureInitialPartitions(connection, options);
                    connection.commit();
                } catch (SQLException | RuntimeException e) {
                    connection.rollback();
                    throw e;
                } finally {
                    connection.setAutoCommit(true);
                }
            }
            TaskSchema.Status status = hasSchemaHistory(connection, schema)
                ? new SchemaMigrator(TaskSchema.scripts(), schema).migrate(connection)
                : TaskSchema.check(schema, TaskSchema.readMeta(connection, schema), TaskSchema.VERSION, List.of());
            if (options.createArchiveTable()) {
                createArchiveTable(connection, schema);
            }
            return status;
        } finally {
            execute(connection, "SELECT pg_advisory_unlock(hashtextextended('" + schema + ".partitioned_history_install', 0))");
        }
    }

    private static TaskSchema.Status installInTransaction(Connection connection, Options options) throws SQLException {
        String schema = options.schema();
        execute(connection, "SELECT pg_advisory_xact_lock(hashtextextended('" + schema + ".partitioned_history_install', 0))");
        String kind = taskRelkind(connection, schema);
        if ("r".equals(kind)) {
            throw unpartitionedError(schema);
        }
        List<String> applied = new ArrayList<>();
        if (kind == null) {
            applyPartitionedBase(connection, options);
            applied.add("V001__tasks_schema.sql");
            applyRemainingScriptsInTransaction(connection, schema, applied);
        } else {
            ensureInitialPartitions(connection, options);
            if (hasSchemaHistory(connection, schema)) {
                applyRemainingScriptsInTransaction(connection, schema, applied);
            }
        }
        if (options.createArchiveTable()) {
            createArchiveTable(connection, schema);
        }
        return TaskSchema.check(schema, TaskSchema.readMeta(connection, schema), TaskSchema.VERSION, applied);
    }

    private static void applyPartitionedBase(Connection connection, Options options) throws SQLException {
        String schema = options.schema();
        long started = System.nanoTime();
        for (String sql : SqlStatements.split(TaskSchema.render(PARTITIONED_V001, schema))) {
            execute(connection, sql);
        }
        ensureInitialPartitions(connection, options);
        execute(connection, """
            CREATE TABLE IF NOT EXISTS %s.schema_history (
                installed_rank  integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                version         integer,
                script          text NOT NULL,
                checksum        text NOT NULL,
                applied_at      timestamptz NOT NULL DEFAULT now(),
                applied_by      text NOT NULL DEFAULT current_user,
                execution_ms    integer NOT NULL,
                revision        integer
            )""".formatted(schema));
        SchemaScript v1 = TaskSchema.scripts().stream()
            .filter(script -> !script.repeatable() && script.number() == 1)
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("Missing V001 script"));
        recordHistory(connection, schema, v1, started);
    }

    private static void applyRemainingScriptsInTransaction(Connection connection, String schema, List<String> applied) throws SQLException {
        Set<Integer> versions = new HashSet<>();
        Map<String, Integer> repeatables = new HashMap<>();
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT version, script, coalesce(revision, 0) FROM " + schema + ".schema_history ORDER BY installed_rank")) {
            while (rs.next()) {
                Integer version = rs.getObject(1, Integer.class);
                if (version != null) {
                    versions.add(version);
                } else {
                    repeatables.put(rs.getString(2), rs.getInt(3));
                }
            }
        }
        for (SchemaScript script : TaskSchema.scripts()) {
            if (!script.repeatable()) {
                if (!versions.contains(script.number())) {
                    long started = System.nanoTime();
                    for (String sql : script.statements(schema)) {
                        execute(connection, sql);
                    }
                    recordHistory(connection, schema, script, started);
                    applied.add(script.name());
                }
            } else {
                Integer recorded = repeatables.get(script.name());
                if (recorded == null || script.revision() > recorded) {
                    long started = System.nanoTime();
                    for (String sql : script.statements(schema)) {
                        execute(connection, sql);
                    }
                    recordHistory(connection, schema, script, started);
                    applied.add(script.name());
                }
            }
        }
    }

    private static void ensureInitialPartitions(Connection connection, Options options) throws SQLException {
        String schema = options.schema();
        long stride = options.partitionStride();
        List<ChildPartition> existing = listChildPartitions(connection, schema);
        long maxUpper = existing.stream()
            .filter(ChildPartition::hasNumericBounds)
            .mapToLong(p -> Objects.requireNonNull(p.upperBound()))
            .max()
            .orElse(0L);
        long requiredUpper = Math.multiplyExact((long) options.initialPartitions(), stride);
        while (maxUpper < requiredUpper) {
            long hi = Math.addExact(maxUpper, stride);
            createPartition(connection, schema, maxUpper, hi, stride);
            maxUpper = hi;
        }
    }

    /** Creates {@code <schema>.task_archive} and its indexes if they do not already exist. */
    public static void createArchiveTable(DataSource dataSource, String schema) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        TaskSchema.validName(schema);
        try (Connection connection = dataSource.getConnection()) {
            createArchiveTable(connection, schema);
        }
    }

    /** Creates {@code <schema>.task_archive} and its indexes on the given connection if they do not already exist. */
    public static void createArchiveTable(Connection connection, String schema) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        TaskSchema.validName(schema);
        for (String sql : SqlStatements.split(TaskSchema.render(ARCHIVE_DDL, schema))) {
            execute(connection, sql);
        }
    }

    // --- Inspection ----------------------------------------------------------------------------

    /** Returns {@code true} if {@code pgtasks.task} is a partitioned table ({@code relkind = 'p'}). */
    public static boolean isPartitioned(DataSource dataSource) throws SQLException {
        return isPartitioned(dataSource, TaskSchema.DEFAULT_SCHEMA);
    }

    /** Returns {@code true} if {@code <schema>.task} is a partitioned table ({@code relkind = 'p'}). */
    public static boolean isPartitioned(DataSource dataSource, String schema) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        TaskSchema.validName(schema);
        try (Connection connection = dataSource.getConnection()) {
            return isPartitioned(connection, schema);
        }
    }

    /** Returns {@code true} if {@code <schema>.task} is a partitioned table ({@code relkind = 'p'}). */
    public static boolean isPartitioned(Connection connection, String schema) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        TaskSchema.validName(schema);
        return "p".equals(taskRelkind(connection, schema));
    }

    /** Lists the numeric range partitions currently attached to {@code pgtasks.task}, ordered by lower bound. */
    public static List<Partition> partitions(DataSource dataSource) throws SQLException {
        return partitions(dataSource, TaskSchema.DEFAULT_SCHEMA);
    }

    /** Lists the numeric range partitions currently attached to {@code <schema>.task}, ordered by lower bound. */
    public static List<Partition> partitions(DataSource dataSource, String schema) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        TaskSchema.validName(schema);
        try (Connection connection = dataSource.getConnection()) {
            return partitions(connection, schema);
        }
    }

    /** Lists the numeric range partitions currently attached to {@code <schema>.task}, ordered by lower bound. */
    public static List<Partition> partitions(Connection connection, String schema) throws SQLException {
        Objects.requireNonNull(connection, "connection");
        TaskSchema.validName(schema);
        if (!isPartitioned(connection, schema)) {
            return List.of();
        }
        return listChildPartitions(connection, schema).stream()
            .filter(ChildPartition::hasNumericBounds)
            .map(p -> new Partition(p.name(), Objects.requireNonNull(p.lowerBound()), Objects.requireNonNull(p.upperBound())))
            .sorted(Comparator.comparingLong(Partition::lowerBound))
            .toList();
    }

    // --- Maintenance ---------------------------------------------------------------------------

    /** Runs partition maintenance on {@value TaskSchema#DEFAULT_SCHEMA} with {@link MaintenanceOptions#defaults()}. */
    public static MaintenanceReport maintain(DataSource dataSource) throws SQLException {
        return maintain(dataSource, MaintenanceOptions.defaults());
    }

    /**
     * Runs one maintenance pass against the store's database, schema and clock: pre-creates upcoming
     * partitions ahead of {@code task_id_seq}, and safely evacuates and drops closed partitions whose
     * finite retentions have all expired. No-op when {@code <schema>.task} is unpartitioned.
     */
    public static MaintenanceReport maintain(PostgresTaskStore store, MaintenanceOptions options) throws SQLException {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(options, "options");
        return maintain(store.dataSource(), options.withSchema(store.schema()), store.clock().instant());
    }

    /**
     * Runs one maintenance pass against {@code dataSource} using the database's current timestamp.
     * No-op when {@code <schema>.task} is unpartitioned.
     */
    public static MaintenanceReport maintain(DataSource dataSource, MaintenanceOptions options) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(options, "options");
        return maintain(dataSource, options, null);
    }

    /**
     * Runs one maintenance pass against {@code dataSource} evaluating retention cutoffs at {@code now}.
     * No-op when {@code <schema>.task} is unpartitioned.
     */
    public static MaintenanceReport maintain(DataSource dataSource, MaintenanceOptions options, @Nullable Instant now) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(options, "options");
        String schema = options.schema();
        try (Connection connection = dataSource.getConnection()) {
            boolean previousAutoCommit = connection.getAutoCommit();
            connection.setAutoCommit(true);
            String previousLockTimeout = null;
            boolean locked = false;
            try {
                TaskSchema.refuseOldServer(connection);
                if (!isPartitioned(connection, schema)) {
                    return MaintenanceReport.EMPTY;
                }
                execute(connection, "SELECT pg_advisory_lock(hashtextextended('" + schema + ".partitioned_history', 0))");
                locked = true;
                previousLockTimeout = setLockTimeout(connection, LOCK_TIMEOUT.toMillis() + "ms");

                Instant effectiveNow = now != null ? now : databaseNow(connection);
                int created = precreatePartitions(connection, options);
                DropOutcome dropOutcome = dropEligiblePartitions(connection, options, effectiveNow);
                MaintenanceReport report = new MaintenanceReport(created, dropOutcome.dropped(), dropOutcome.archivedRows(), dropOutcome.skipped());
                if (report.created() > 0 || report.dropped() > 0 || report.archivedRows() > 0) {
                    LOGGER.info("Partition maintenance on {}: created {}, dropped {}, archived {} rows, skipped {}",
                        schema, report.created(), report.dropped(), report.archivedRows(), report.skippedPartitions().size());
                }
                return report;
            } finally {
                try {
                    if (previousLockTimeout != null) {
                        setLockTimeout(connection, previousLockTimeout);
                    }
                } finally {
                    try {
                        if (locked) {
                            execute(connection, "SELECT pg_advisory_unlock(hashtextextended('" + schema + ".partitioned_history', 0))");
                        }
                    } finally {
                        connection.setAutoCommit(previousAutoCommit);
                    }
                }
            }
        }
    }

    /**
     * Pre-creates upcoming partitions under a transaction-scoped advisory lock so {@code task_id_seq}
     * always has at least {@code options.partitionsAhead()} partitions ahead of its current one.
     */
    private static int precreatePartitions(Connection connection, MaintenanceOptions options) throws SQLException {
        String schema = options.schema();
        long stride = options.partitionStride();
        int created = 0;
        connection.setAutoCommit(false);
        try {
            execute(connection, "SELECT pg_advisory_xact_lock(hashtextextended('" + schema + ".partitioned_history.create', 0))");
            long currentSeq = currentSequenceValue(connection, schema);
            List<ChildPartition> existing = listChildPartitions(connection, schema).stream()
                .filter(p -> !p.detachPending() && p.hasNumericBounds())
                .sorted(Comparator.comparingLong(p -> Objects.requireNonNull(p.lowerBound())))
                .toList();
            long maxUpper = existing.stream()
                .mapToLong(p -> Objects.requireNonNull(p.upperBound()))
                .max()
                .orElse(0L);
            long probeId = Math.max(currentSeq, 1L);
            long currentUpper = existing.stream()
                .filter(p -> Objects.requireNonNull(p.lowerBound()) <= probeId && probeId < Objects.requireNonNull(p.upperBound()))
                .mapToLong(p -> Objects.requireNonNull(p.upperBound()))
                .findFirst()
                .orElseGet(() -> ((probeId / stride) + 1L) * stride);
            long aheadSpan = Math.multiplyExact((long) options.partitionsAhead(), stride);
            long requiredUpper = Math.addExact(currentUpper, aheadSpan);

            while (maxUpper < requiredUpper) {
                long hi = Math.addExact(maxUpper, stride);
                createPartition(connection, schema, maxUpper, hi, stride);
                created++;
                maxUpper = hi;
            }
            connection.commit();
            return created;
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private record DropOutcome(int dropped, long archivedRows, List<String> skipped) {
    }

    private static DropOutcome dropEligiblePartitions(Connection connection, MaintenanceOptions options, Instant now) throws SQLException {
        String schema = options.schema();
        long currentSeq = currentSequenceValue(connection, schema);
        List<ChildPartition> children = listChildPartitions(connection, schema).stream()
            .sorted(Comparator.comparingLong(p -> p.lowerBound() == null ? Long.MAX_VALUE : p.lowerBound()))
            .toList();
        List<String> allOutcomes = outcomeLabels(connection, schema);
        List<TopicRetention> topics = loadTopicRetentions(connection, schema, now);
        boolean archiveExists = relationExists(connection, schema, "task_archive");

        int dropped = 0;
        long archivedRows = 0L;
        List<String> skipped = new ArrayList<>();

        for (ChildPartition child : children) {
            if (!child.hasNumericBounds()) {
                skipped.add(child.name());
                continue;
            }
            long lo = Objects.requireNonNull(child.lowerBound());
            long hi = Objects.requireNonNull(child.upperBound());

            // Only closed partitions (hi <= currentSeq) or interrupted detach-pending ones are candidates.
            if (!child.detachPending() && hi > currentSeq) {
                continue;
            }

            if (child.detachPending()) {
                execute(connection, "ALTER TABLE " + schema + ".task DETACH PARTITION " + schema + "." + child.name() + " FINALIZE");
                if (hasQueuedRows(connection, schema, lo, hi)
                    || hasUnfinishedOrUnexpiredRows(connection, schema, child.name(), topics)) {
                    reattachPartition(connection, schema, child.name(), lo, hi);
                    skipped.add(child.name());
                    continue;
                }
                List<EvacuateTarget> targets = findEvacuationTargets(connection, schema, child.name(), topics, allOutcomes, options);
                if (targets == null) {
                    reattachPartition(connection, schema, child.name(), lo, hi);
                    skipped.add(child.name());
                    continue;
                }
                if (!targets.isEmpty()) {
                    archivedRows += evacuateRows(connection, schema, child.name(), targets, archiveExists);
                }
                execute(connection, "DROP TABLE " + schema + "." + child.name());
                dropped++;
                continue;
            }

            // 1. Refuse to drop if any unfinished or dead-lettered task in queue belongs to [lo, hi).
            if (hasQueuedRows(connection, schema, lo, hi)) {
                skipped.add(child.name());
                continue;
            }

            // 2. Refuse to drop if any row in the partition is unfinished or not yet expired under finite retention.
            if (hasUnfinishedOrUnexpiredRows(connection, schema, child.name(), topics)) {
                skipped.add(child.name());
                continue;
            }

            // 3. Identify rows belonging to retainForever outcomes or configured archiveTopics.
            List<EvacuateTarget> targets = findEvacuationTargets(connection, schema, child.name(), topics, allOutcomes, options);
            if (targets == null) {
                // retainForever or archive-topic rows exist, and evacuateToArchive is disabled: refuse to drop.
                skipped.add(child.name());
                continue;
            }

            // 4. Evacuate matching rows into task_archive inside a transaction before detaching.
            if (!targets.isEmpty()) {
                archivedRows += evacuateRows(connection, schema, child.name(), targets, archiveExists);
            }

            // 5. Detach concurrently (must run outside a transaction block, autoCommit = true).
            execute(connection, "ALTER TABLE " + schema + ".task DETACH PARTITION " + schema + "." + child.name() + " CONCURRENTLY");

            // 6. Post-detach guard: zero new rows can route here now; verify no late in-flight txn committed
            //    unfinished/unexpired rows during detach phase 1, and evacuate any late retainForever/archive rows.
            if (hasQueuedRows(connection, schema, lo, hi)
                || hasUnfinishedOrUnexpiredRows(connection, schema, child.name(), topics)) {
                reattachPartition(connection, schema, child.name(), lo, hi);
                skipped.add(child.name());
                continue;
            }
            List<EvacuateTarget> lateTargets = findEvacuationTargets(connection, schema, child.name(), topics, allOutcomes, options);
            if (lateTargets == null) {
                reattachPartition(connection, schema, child.name(), lo, hi);
                skipped.add(child.name());
                continue;
            }
            if (!lateTargets.isEmpty()) {
                archivedRows += evacuateRows(connection, schema, child.name(), lateTargets, archiveExists);
            }

            // 7. Drop the detached partition in O(1).
            execute(connection, "DROP TABLE " + schema + "." + child.name());
            dropped++;
        }
        return new DropOutcome(dropped, archivedRows, skipped);
    }

    private static boolean hasQueuedRows(Connection connection, String schema, long lo, long hi) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
            "SELECT EXISTS (SELECT 1 FROM " + schema + ".queue WHERE task_id >= ? AND task_id < ?)")) {
            statement.setLong(1, lo);
            statement.setLong(2, hi);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    /**
     * Checks whether the child partition still holds any unfinished row ({@code outcome IS NULL}) or
     * any row whose finite retention has not expired yet. Every probe binds {@code (topic_id, outcome,
     * completed_at)} so Postgres uses the child's {@code task_completed_idx} B-tree directly.
     */
    private static boolean hasUnfinishedOrUnexpiredRows(Connection connection, String schema, String child, List<TopicRetention> topics) throws SQLException {
        String unfinishedSql = "SELECT EXISTS (SELECT 1 FROM " + schema + "." + child + " WHERE topic_id = ? AND outcome IS NULL)";
        String unexpiredSql = "SELECT EXISTS (SELECT 1 FROM " + schema + "." + child
            + " WHERE topic_id = ? AND outcome = ?::" + schema + ".task_outcome AND completed_at >= ?)";
        try (PreparedStatement unfinished = connection.prepareStatement(unfinishedSql);
             PreparedStatement unexpired = connection.prepareStatement(unexpiredSql)) {
            for (TopicRetention topic : topics) {
                unfinished.setInt(1, topic.id());
                try (ResultSet rs = unfinished.executeQuery()) {
                    rs.next();
                    if (rs.getBoolean(1)) {
                        return true;
                    }
                }
                for (Map.Entry<String, Instant> entry : topic.finiteCutoffs().entrySet()) {
                    unexpired.setInt(1, topic.id());
                    unexpired.setString(2, entry.getKey());
                    unexpired.setObject(3, OffsetDateTime.ofInstant(entry.getValue(), ZoneOffset.UTC));
                    try (ResultSet rs = unexpired.executeQuery()) {
                        rs.next();
                        if (rs.getBoolean(1)) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    /**
     * Finds every {@code (topic, outcome)} pair present in the child partition that must be preserved
     * (either because its outcome is {@code retainForever} or its topic is in {@code archiveTopics}).
     *
     * @return the pairs to evacuate, an empty list if none exist, or {@code null} when such rows exist
     *         but {@code options.evacuateToArchive()} is disabled (refuse to drop!)
     */
    private static @Nullable List<EvacuateTarget> findEvacuationTargets(Connection connection, String schema, String child,
                                                                        List<TopicRetention> topics, List<String> allOutcomes,
                                                                        MaintenanceOptions options) throws SQLException {
        List<EvacuateTarget> targets = new ArrayList<>();
        String existsSql = "SELECT EXISTS (SELECT 1 FROM " + schema + "." + child
            + " WHERE topic_id = ? AND outcome = ?::" + schema + ".task_outcome)";
        try (PreparedStatement exists = connection.prepareStatement(existsSql)) {
            for (TopicRetention topic : topics) {
                boolean archiveTopic = options.archiveTopics().contains(topic.name());
                for (String outcome : allOutcomes) {
                    boolean retainForever = !topic.finiteCutoffs().containsKey(outcome);
                    if (!retainForever && !archiveTopic) {
                        continue;
                    }
                    exists.setInt(1, topic.id());
                    exists.setString(2, outcome);
                    try (ResultSet rs = exists.executeQuery()) {
                        rs.next();
                        if (rs.getBoolean(1)) {
                            if (!options.evacuateToArchive()) {
                                return null;
                            }
                            targets.add(new EvacuateTarget(topic.id(), topic.name(), outcome));
                        }
                    }
                }
            }
        }
        return targets;
    }

    private static long evacuateRows(Connection connection, String schema, String child,
                                     List<EvacuateTarget> targets, boolean archiveExists) throws SQLException {
        if (!archiveExists) {
            throw new TaskSchemaException("Cannot evacuate rows from " + schema + "." + child + ": " + schema + ".task_archive does not exist. "
                + "Create it with PartitionedHistory.createArchiveTable(dataSource, \"" + schema + "\") or install with withCreateArchiveTable(true).");
        }
        String insertSql = """
            INSERT INTO %s.task_archive (
                id, topic_id, topic_name, identifier, reference, payload, payload_type,
                parent_id, root_id, headers, created_at, outcome, previous_outcome,
                output, error, attempts, completed_at
            )
            SELECT t.id, t.topic_id, ?, t.identifier, t.reference, t.payload, t.payload_type,
                   t.parent_id, t.root_id, t.headers, t.created_at, t.outcome, t.previous_outcome,
                   t.output, t.error, t.attempts, t.completed_at
            FROM %s.%s t
            WHERE t.topic_id = ? AND t.outcome = ?::%s.task_outcome
            ON CONFLICT (id) DO NOTHING
            """.formatted(schema, schema, child, schema);
        long copied = 0L;
        connection.setAutoCommit(false);
        try {
            try (PreparedStatement statement = connection.prepareStatement(insertSql)) {
                for (EvacuateTarget target : targets) {
                    statement.setString(1, target.topicName());
                    statement.setInt(2, target.topicId());
                    statement.setString(3, target.outcome());
                    copied += statement.executeUpdate();
                }
            }
            connection.commit();
            return copied;
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private static void reattachPartition(Connection connection, String schema, String child, long lo, long hi) throws SQLException {
        execute(connection, "ALTER TABLE " + schema + ".task ATTACH PARTITION " + schema + "." + child
            + " FOR VALUES FROM (" + lo + ") TO (" + hi + ")");
    }

    // --- Catalog & SQL helpers -----------------------------------------------------------------

    private static void createPartition(Connection connection, String schema, long lo, long hi, long stride) throws SQLException {
        String name = partitionName(connection, schema, lo, hi, stride);
        execute(connection, "CREATE TABLE IF NOT EXISTS " + schema + "." + name
            + " PARTITION OF " + schema + ".task FOR VALUES FROM (" + lo + ") TO (" + hi + ")"
            + " WITH (autovacuum_vacuum_scale_factor = 0.01)");
    }

    private static String partitionName(Connection connection, String schema, long lo, long hi, long stride) throws SQLException {
        String candidate = lo % stride == 0 ? "task_p_" + (lo / stride) : "task_p_" + lo;
        if (!relationExists(connection, schema, candidate)) {
            return candidate;
        }
        return "task_p_" + lo + "_" + hi;
    }

    private static List<ChildPartition> listChildPartitions(Connection connection, String schema) throws SQLException {
        List<ChildPartition> result = new ArrayList<>();
        String sql = """
            SELECT c.relname, pg_get_expr(c.relpartbound, c.oid), i.inhdetachpending
            FROM pg_inherits i
            JOIN pg_class c ON c.oid = i.inhrelid
            JOIN pg_class p ON p.oid = i.inhparent
            JOIN pg_namespace n ON n.oid = p.relnamespace
            WHERE n.nspname = ? AND p.relname = 'task'
            ORDER BY c.relname
            """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, schema);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String bound = rs.getString(2);
                    boolean detachPending = rs.getBoolean(3);
                    Matcher matcher = bound == null ? null : RANGE_BOUND.matcher(bound);
                    if (matcher != null && matcher.matches()) {
                        result.add(new ChildPartition(name, Long.parseLong(matcher.group(1)), Long.parseLong(matcher.group(2)), detachPending));
                    } else {
                        result.add(new ChildPartition(name, null, null, detachPending));
                    }
                }
            }
        }
        return result;
    }

    private static long currentSequenceValue(Connection connection, String schema) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT last_value, is_called FROM " + schema + ".task_id_seq")) {
            rs.next();
            return rs.getBoolean(2) ? rs.getLong(1) : 0L;
        }
    }

    private static Instant databaseNow(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT clock_timestamp()")) {
            rs.next();
            return Objects.requireNonNull(rs.getObject(1, OffsetDateTime.class), "clock_timestamp").toInstant();
        }
    }

    private static List<String> outcomeLabels(Connection connection, String schema) throws SQLException {
        List<String> labels = new ArrayList<>();
        String sql = """
            SELECT e.enumlabel
            FROM pg_enum e
            JOIN pg_type t ON t.oid = e.enumtypid
            JOIN pg_namespace n ON n.oid = t.typnamespace
            WHERE n.nspname = ? AND t.typname = 'task_outcome'
            ORDER BY e.enumsortorder
            """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, schema);
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    labels.add(rs.getString(1));
                }
            }
        }
        return labels;
    }

    private static List<TopicRetention> loadTopicRetentions(Connection connection, String schema, Instant now) throws SQLException {
        Map<Integer, TopicRetention> byId = new LinkedHashMap<>();
        String sql = """
            SELECT t.id, t.name, r.key, r.value
            FROM %s.topic t
            LEFT JOIN LATERAL jsonb_each_text(t.retention) AS r ON true
            ORDER BY t.id
            """.formatted(schema);
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            while (rs.next()) {
                int id = rs.getInt(1);
                String name = rs.getString(2);
                TopicRetention topic = byId.computeIfAbsent(id, ignored -> new TopicRetention(id, name, new LinkedHashMap<>()));
                String outcome = rs.getString(3);
                String periodText = rs.getString(4);
                if (outcome != null && periodText != null) {
                    try {
                        Period period = Period.parse(periodText);
                        topic.finiteCutoffs().put(outcome, now.atZone(ZoneOffset.UTC).minus(period).toInstant());
                    } catch (DateTimeParseException e) {
                        LOGGER.warn("Topic {} ({}) keeps its {} tasks forever: its retention '{}' is not an ISO period",
                            id, name, outcome, periodText);
                    }
                }
            }
        }
        return List.copyOf(byId.values());
    }

    private static @Nullable String taskRelkind(Connection connection, String schema) throws SQLException {
        String sql = """
            SELECT c.relkind::text
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ? AND c.relname = 'task'
            """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, schema);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static boolean relationExists(Connection connection, String schema, String table) throws SQLException {
        String sql = """
            SELECT EXISTS (
                SELECT 1 FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = ? AND c.relname = ?
            )
            """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, schema);
            statement.setString(2, table);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }

    private static boolean hasSchemaHistory(Connection connection, String schema) throws SQLException {
        return relationExists(connection, schema, "schema_history");
    }

    private static String setLockTimeout(Connection connection, String value) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
            "SELECT current_setting('lock_timeout'), set_config('lock_timeout', ?, false)")) {
            statement.setString(1, value);
            try (ResultSet rs = statement.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private static void recordHistory(Connection connection, String schema, SchemaScript script, long started) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
            "INSERT INTO " + schema + ".schema_history (version, script, checksum, execution_ms, revision) VALUES (?, ?, ?, ?, ?)")) {
            statement.setObject(1, script.version());
            statement.setString(2, script.name());
            statement.setString(3, script.checksum());
            statement.setInt(4, (int) ((System.nanoTime() - started) / 1_000_000));
            statement.setObject(5, script.repeatable() ? script.revision() : null, java.sql.Types.INTEGER);
            statement.executeUpdate();
        }
    }

    private static TaskSchemaException unpartitionedError(String schema) {
        return new TaskSchemaException("The " + schema + ".task table already exists and is not partitioned. "
            + "PartitionedHistory.install(...) must run on a fresh schema.");
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
