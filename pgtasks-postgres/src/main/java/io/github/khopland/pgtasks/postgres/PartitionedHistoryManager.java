package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.spi.TaskStore;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provisions and maintains {@code PARTITION BY RANGE (completed_at)} history for {@code pgtasks.task}.
 * Reuses {@code V001__tasks_schema.sql} as the single source of truth for every other table, type
 * and index, substituting only the {@code task} table definition so the partitioned layout can
 * never drift from the standard schema.
 */
final class PartitionedHistoryManager {

    private static final Logger LOGGER = LoggerFactory.getLogger(PartitionedHistoryManager.class);
    private static final Duration LOCK_TIMEOUT = Duration.ofSeconds(5);
    private static final DateTimeFormatter PARTITION_NAME_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss").withZone(ZoneOffset.UTC);

    /** Postgres' {@code pg_get_expr(relpartbound, oid)} format for range bounds (with UTC session timezone). */
    private static final Pattern RANGE_BOUND = Pattern.compile(
        "FOR VALUES FROM \\('([^']+)'\\) TO \\('([^']+)'\\)");

    private static final String PARTITIONED_TASK_DDL = """
        CREATE TABLE ${pgtasks_schema}.task (
            id                bigint NOT NULL,
            topic_id          integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id),
            identifier        text NOT NULL,
            reference         text,
            payload           text,
            payload_type      text,
            parent_id         bigint,
            root_id           bigint,
            headers           jsonb,
            created_at        timestamptz NOT NULL,
            outcome           ${pgtasks_schema}.task_outcome NOT NULL,
            previous_outcome  ${pgtasks_schema}.task_outcome,
            output            text,
            error             jsonb,
            attempts          integer NOT NULL DEFAULT 0,
            completed_at      timestamptz NOT NULL,
            PRIMARY KEY (completed_at, id)
        ) PARTITION BY RANGE (completed_at);
        CREATE INDEX task_id_idx ON ${pgtasks_schema}.task (id);
        """;

    private static final String ARCHIVE_TABLE_DDL = """
        CREATE TABLE IF NOT EXISTS ${pgtasks_schema}.task_archive (
            id                bigint PRIMARY KEY,
            topic_id          integer NOT NULL REFERENCES ${pgtasks_schema}.topic (id),
            identifier        text NOT NULL,
            reference         text,
            payload           text,
            payload_type      text,
            parent_id         bigint,
            root_id           bigint,
            headers           jsonb,
            created_at        timestamptz NOT NULL,
            outcome           ${pgtasks_schema}.task_outcome NOT NULL,
            previous_outcome  ${pgtasks_schema}.task_outcome,
            output            text,
            error             jsonb,
            attempts          integer NOT NULL DEFAULT 0,
            completed_at      timestamptz NOT NULL
        );
        CREATE INDEX IF NOT EXISTS task_archive_identifier_idx ON ${pgtasks_schema}.task_archive (topic_id, identifier, id);
        CREATE INDEX IF NOT EXISTS task_archive_completed_idx ON ${pgtasks_schema}.task_archive (topic_id, outcome, completed_at);
        """;

    private record ChildPartition(String name, @Nullable Instant lower, @Nullable Instant upper, boolean detachPending) {
        boolean hasBounds() {
            return lower != null && upper != null;
        }
    }

    private record TopicPolicy(int id, String name, Map<Outcome, Retention> retentions) {
    }

    private record EvacuateTarget(int topicId, Outcome outcome) {
    }

    private PartitionedHistoryManager() {
    }

    /**
     * Provisions a fresh schema with {@code pgtasks.task} partitioned by {@code RANGE (completed_at)},
     * or verifies an already-partitioned schema and ensures upcoming partitions exist. Refuses to
     * run against an existing unpartitioned table.
     */
    static void installIfNeeded(Connection connection, String schema, PostgresHistory history) throws SQLException {
        boolean autoCommit = connection.getAutoCommit();
        connection.setAutoCommit(true);
        execute(connection, "SELECT pg_advisory_lock(hashtextextended('" + schema + ".schema_history', 0))");
        String previousLockTimeout = null;
        try {
            previousLockTimeout = setLockTimeout(connection, LOCK_TIMEOUT.toMillis() + "ms");
            String relkind = taskRelkind(connection, schema);
            if ("r".equals(relkind)) {
                throw new TaskSchemaException("The " + schema + ".task table already exists as an unpartitioned table; "
                    + "PostgresHistory.partitioned() must be configured on a fresh schema.");
            }
            Instant now = databaseNow(connection);
            if (relkind == null) {
                applyPartitionedV001(connection, schema, history, now);
            } else {
                // Already partitioned: ensure archive table (if requested) and initial partitions exist.
                connection.setAutoCommit(false);
                try {
                    if (history.evacuateToArchive()) {
                        applyScript(connection, ARCHIVE_TABLE_DDL, schema);
                    }
                    ensurePartitions(connection, schema, history, now);
                    connection.commit();
                } catch (SQLException | RuntimeException e) {
                    connection.rollback();
                    throw e;
                } finally {
                    connection.setAutoCommit(true);
                }
            }
        } finally {
            try {
                if (previousLockTimeout != null) {
                    setLockTimeout(connection, previousLockTimeout);
                }
            } finally {
                try {
                    execute(connection, "SELECT pg_advisory_unlock(hashtextextended('" + schema + ".schema_history', 0))");
                } finally {
                    connection.setAutoCommit(autoCommit);
                }
            }
        }
    }

    private static void applyPartitionedV001(Connection connection, String schema, PostgresHistory history, Instant now) throws SQLException {
        SchemaScript v001 = TaskSchema.scripts().stream()
            .filter(s -> !s.repeatable() && s.number() == 1)
            .findFirst()
            .orElseThrow(() -> new IllegalStateException("Missing V001 schema script"));
        List<String> statements = v001.statements(schema);
        List<String> partitionedTask = SqlStatements.split(TaskSchema.render(PARTITIONED_TASK_DDL, schema));

        connection.setAutoCommit(false);
        long started = System.nanoTime();
        try {
            execute(connection, "CREATE SCHEMA IF NOT EXISTS " + schema);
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

            boolean replacedTask = false;
            for (String stmt : statements) {
                if (!replacedTask && isCreateTaskTable(stmt, schema)) {
                    for (String partStmt : partitionedTask) {
                        execute(connection, partStmt);
                    }
                    replacedTask = true;
                } else {
                    execute(connection, stmt);
                }
            }
            if (!replacedTask) {
                throw new IllegalStateException("Could not locate CREATE TABLE " + schema + ".task in V001__tasks_schema.sql");
            }
            if (history.evacuateToArchive()) {
                applyScript(connection, ARCHIVE_TABLE_DDL, schema);
            }
            ensurePartitions(connection, schema, history, now);

            try (PreparedStatement insert = connection.prepareStatement(
                "INSERT INTO " + schema + ".schema_history (version, script, checksum, execution_ms, revision) VALUES (?, ?, ?, ?, ?)")) {
                insert.setInt(1, 1);
                insert.setString(2, v001.name());
                insert.setString(3, v001.checksum());
                insert.setInt(4, (int) ((System.nanoTime() - started) / 1_000_000));
                insert.setObject(5, null, java.sql.Types.INTEGER);
                insert.executeUpdate();
            }
            connection.commit();
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private static boolean isCreateTaskTable(String statement, String schema) {
        String normalized = statement.replaceAll("\\s+", " ").trim();
        return normalized.contains("CREATE TABLE " + schema + ".task (")
            || normalized.contains("CREATE TABLE " + schema + ".task(");
    }

    /**
     * Runs one bounded maintenance pass on a partitioned {@code pgtasks.task} table: pre-creates
     * upcoming time partitions, evacuates {@code Retention.forever()} outcomes and configured
     * archive topics to {@code task_archive}, and drops expired partitions via
     * {@code DETACH PARTITION CONCURRENTLY} + {@code DROP TABLE}.
     *
     * @return report if {@code task} is partitioned, or {@code null} if it is unpartitioned
     */
    static TaskStore.@Nullable MaintenanceReport maintain(DataSource dataSource, String schema, PostgresHistory history,
                                                          Instant now, Duration budget, BooleanSupplier stillLeading) throws SQLException {
        long deadline = System.nanoTime() + budget.toNanos();
        try (Connection connection = dataSource.getConnection()) {
            boolean autoCommit = connection.getAutoCommit();
            connection.setAutoCommit(true);
            String previousLockTimeout = null;
            try {
                if (!"p".equals(taskRelkind(connection, schema))) {
                    return null;
                }
                previousLockTimeout = setLockTimeout(connection, LOCK_TIMEOUT.toMillis() + "ms");

                int created;
                connection.setAutoCommit(false);
                try {
                    execute(connection, "SELECT pg_advisory_xact_lock(hashtextextended('" + schema + ".task_partitions', 0))");
                    created = ensurePartitions(connection, schema, history, now);
                    connection.commit();
                } catch (SQLException | RuntimeException e) {
                    connection.rollback();
                    throw e;
                } finally {
                    connection.setAutoCommit(true);
                }

                List<ChildPartition> children = listChildPartitions(connection, schema);
                List<TopicPolicy> topics = loadTopicPolicies(connection, schema);
                boolean archiveExists = relationExists(connection, schema, "task_archive");

                int dropped = 0;
                long archivedRows = 0L;
                boolean withinBudget = true;

                for (ChildPartition child : children) {
                    if (!stillLeading.getAsBoolean()) {
                        break;
                    }
                    if (System.nanoTime() > deadline) {
                        withinBudget = false;
                        break;
                    }
                    if (!child.hasBounds()) {
                        continue;
                    }
                    Instant upper = Objects.requireNonNull(child.upper());
                    // Only closed partitions (or interrupted detach-pending ones) are drop candidates.
                    if (!child.detachPending() && upper.isAfter(now)) {
                        continue;
                    }

                    if (child.detachPending()) {
                        execute(connection, "ALTER TABLE " + schema + ".task DETACH PARTITION " + schema + "." + child.name() + " FINALIZE");
                        List<EvacuateTarget> targets = findEvacuationTargets(connection, schema, child.name(), topics, history);
                        if (targets == null) {
                            // Keep detached table intact rather than losing forever/archive rows.
                            LOGGER.warn("Finalized detach of {}.{}, but it holds forever/archive rows with evacuation disabled; leaving detached table intact",
                                schema, child.name());
                            continue;
                        }
                        if (!targets.isEmpty() && archiveExists) {
                            archivedRows += evacuateRows(connection, schema, child.name(), targets);
                        }
                        execute(connection, "DROP TABLE " + schema + "." + child.name());
                        dropped++;
                        continue;
                    }

                    if (hasUnexpiredFiniteRows(connection, schema, child, topics, now)) {
                        continue;
                    }
                    List<EvacuateTarget> targets = findEvacuationTargets(connection, schema, child.name(), topics, history);
                    if (targets == null) {
                        continue;
                    }
                    if (!targets.isEmpty()) {
                        if (!archiveExists) {
                            LOGGER.warn("Skipping drop of {}.{}: archive evacuation is needed, but {}.task_archive does not exist",
                                schema, child.name(), schema);
                            continue;
                        }
                        archivedRows += evacuateRows(connection, schema, child.name(), targets);
                    }

                    // DETACH CONCURRENTLY must run outside a transaction block.
                    execute(connection, "ALTER TABLE " + schema + ".task DETACH PARTITION " + schema + "." + child.name() + " CONCURRENTLY");
                    // Final evacuation pass in case an in-flight completion committed during detach phase 1.
                    if (!targets.isEmpty() && archiveExists) {
                        archivedRows += evacuateRows(connection, schema, child.name(), targets);
                    }
                    execute(connection, "DROP TABLE " + schema + "." + child.name());
                    dropped++;
                }

                return TaskStore.MaintenanceReport.builder()
                    .partitionsCreated(created)
                    .partitionsDropped(dropped)
                    .archivedRows(archivedRows)
                    .completedWithinBudget(withinBudget)
                    .build();
            } finally {
                try {
                    if (previousLockTimeout != null) {
                        setLockTimeout(connection, previousLockTimeout);
                    }
                } finally {
                    connection.setAutoCommit(autoCommit);
                }
            }
        }
    }

    /** Ensures partitions exist from 1 bucket before {@code now} through {@code partitionsAhead} buckets after {@code now}. */
    static int ensurePartitions(Connection connection, String schema, PostgresHistory history, Instant now) throws SQLException {
        long stepSeconds = history.partitionDuration().toSeconds();
        long currentBucket = Math.floorDiv(now.getEpochSecond(), stepSeconds);
        long firstBucket = currentBucket - 1;
        long lastBucket = currentBucket + history.partitionsAhead();

        List<ChildPartition> existing = listChildPartitions(connection, schema);
        int created = 0;
        for (long bucket = firstBucket; bucket <= lastBucket; bucket++) {
            Instant lo = Instant.ofEpochSecond(bucket * stepSeconds);
            Instant hi = Instant.ofEpochSecond((bucket + 1) * stepSeconds);
            boolean overlaps = existing.stream().anyMatch(child ->
                child.hasBounds() && Objects.requireNonNull(child.lower()).isBefore(hi) && Objects.requireNonNull(child.upper()).isAfter(lo));
            if (overlaps) {
                continue;
            }
            String partName = "task_p_" + PARTITION_NAME_FMT.format(lo);
            String ddl = """
                CREATE TABLE IF NOT EXISTS %s.%s PARTITION OF %s.task
                FOR VALUES FROM ('%s') TO ('%s')
                WITH (autovacuum_vacuum_scale_factor = 0.01)
                """.formatted(schema, partName, schema, lo.toString(), hi.toString());
            execute(connection, ddl);
            created++;
        }
        return created;
    }

    private static boolean hasUnexpiredFiniteRows(Connection connection, String schema, ChildPartition child,
                                                  List<TopicPolicy> topics, Instant now) throws SQLException {
        Instant upper = Objects.requireNonNull(child.upper());
        for (TopicPolicy topic : topics) {
            for (Outcome outcome : Outcome.values()) {
                Retention policy = topic.retentions().getOrDefault(outcome, Retention.forever());
                if (policy.isForever() || policy.isNone()) {
                    continue;
                }
                Instant cutoff = now.minus(Objects.requireNonNull(policy.duration()));
                if (!upper.isAfter(cutoff)) {
                    // Every row in [lower, upper) completed strictly before cutoff.
                    continue;
                }
                String sql = "SELECT EXISTS (SELECT 1 FROM " + schema + "." + child.name()
                    + " WHERE topic_id = ? AND outcome = ?::" + schema + ".task_outcome AND completed_at >= ?)";
                try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                    stmt.setInt(1, topic.id());
                    stmt.setString(2, outcome.label());
                    stmt.setObject(3, OffsetDateTime.ofInstant(cutoff, ZoneOffset.UTC));
                    try (ResultSet rs = stmt.executeQuery()) {
                        if (rs.next() && rs.getBoolean(1)) {
                            return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    /**
     * Returns (topic, outcome) pairs needing evacuation from this child partition, or {@code null}
     * if forever/archive rows exist and evacuation is disabled (meaning the partition must not be dropped).
     */
    private static @Nullable List<EvacuateTarget> findEvacuationTargets(Connection connection, String schema, String childName,
                                                                        List<TopicPolicy> topics, PostgresHistory history) throws SQLException {
        List<EvacuateTarget> targets = new ArrayList<>();
        for (TopicPolicy topic : topics) {
            boolean archiveTopic = history.archiveTopics().contains(topic.name());
            for (Outcome outcome : Outcome.values()) {
                Retention policy = topic.retentions().getOrDefault(outcome, Retention.forever());
                if (!policy.isForever() && !archiveTopic) {
                    continue;
                }
                String sql = "SELECT EXISTS (SELECT 1 FROM " + schema + "." + childName
                    + " WHERE topic_id = ? AND outcome = ?::" + schema + ".task_outcome)";
                try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                    stmt.setInt(1, topic.id());
                    stmt.setString(2, outcome.label());
                    try (ResultSet rs = stmt.executeQuery()) {
                        if (rs.next() && rs.getBoolean(1)) {
                            if (!history.evacuateToArchive()) {
                                return null;
                            }
                            targets.add(new EvacuateTarget(topic.id(), outcome));
                        }
                    }
                }
            }
        }
        return targets;
    }

    private static long evacuateRows(Connection connection, String schema, String childName, List<EvacuateTarget> targets) throws SQLException {
        long evacuated = 0L;
        connection.setAutoCommit(false);
        try {
            String sql = """
                INSERT INTO %1$s.task_archive (
                    id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id,
                    headers, created_at, outcome, previous_outcome, output, error, attempts, completed_at
                )
                SELECT id, topic_id, identifier, reference, payload, payload_type, parent_id, root_id,
                       headers, created_at, outcome, previous_outcome, output, error, attempts, completed_at
                FROM %1$s.%2$s
                WHERE topic_id = ? AND outcome = ?::%1$s.task_outcome
                ON CONFLICT (id) DO NOTHING
                """.formatted(schema, childName);
            try (PreparedStatement stmt = connection.prepareStatement(sql)) {
                for (EvacuateTarget target : targets) {
                    stmt.setInt(1, target.topicId());
                    stmt.setString(2, target.outcome().label());
                    evacuated += stmt.executeUpdate();
                }
            }
            connection.commit();
            return evacuated;
        } catch (SQLException | RuntimeException e) {
            connection.rollback();
            throw e;
        } finally {
            connection.setAutoCommit(true);
        }
    }

    private static List<ChildPartition> listChildPartitions(Connection connection, String schema) throws SQLException {
        List<ChildPartition> children = new ArrayList<>();
        String sql = """
            SELECT child.relname,
                   pg_get_expr(child.relpartbound, child.oid) AS bound,
                   i.inhdetachpending
            FROM pg_inherits i
            JOIN pg_class child ON child.oid = i.inhrelid
            WHERE i.inhparent = (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                                 WHERE n.nspname = ? AND c.relname = 'task')
            ORDER BY child.relname
            """;
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, schema);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String name = rs.getString(1);
                    String bound = rs.getString(2);
                    boolean detachPending = rs.getBoolean(3);
                    Instant lo = null;
                    Instant hi = null;
                    if (bound != null) {
                        Matcher m = RANGE_BOUND.matcher(bound);
                        if (m.find()) {
                            lo = parsePgTimestamptz(connection, m.group(1));
                            hi = parsePgTimestamptz(connection, m.group(2));
                        }
                    }
                    children.add(new ChildPartition(name, lo, hi, detachPending));
                }
            }
        }
        children.sort(Comparator.comparing(c -> c.lower() == null ? Instant.MAX : c.lower()));
        return children;
    }

    private static Instant parsePgTimestamptz(Connection connection, String literal) throws SQLException {
        try (PreparedStatement stmt = connection.prepareStatement("SELECT ?::timestamptz")) {
            stmt.setString(1, literal);
            try (ResultSet rs = stmt.executeQuery()) {
                rs.next();
                return Objects.requireNonNull(rs.getObject(1, OffsetDateTime.class)).toInstant();
            }
        }
    }

    private static List<TopicPolicy> loadTopicPolicies(Connection connection, String schema) throws SQLException {
        Map<Integer, String> names = new HashMap<>();
        Map<Integer, Map<Outcome, Retention>> policies = new HashMap<>();
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT id, name FROM " + schema + ".topic ORDER BY id")) {
            while (rs.next()) {
                int id = rs.getInt(1);
                names.put(id, rs.getString(2));
                policies.put(id, new HashMap<>());
            }
        }
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("""
                 SELECT t.id, r.key, r.value
                 FROM %s.topic t
                 CROSS JOIN LATERAL jsonb_each_text(t.retention) AS r
                 """.formatted(schema))) {
            while (rs.next()) {
                int id = rs.getInt(1);
                String label = rs.getString(2);
                String value = rs.getString(3);
                Outcome outcome = outcomeByLabel(label);
                if (outcome != null) {
                    try {
                        Map<Outcome, Retention> map = policies.get(id);
                        if (map != null) {
                            map.put(outcome, Retention.parse(value));
                        }
                    } catch (IllegalArgumentException e) {
                        LOGGER.warn("Topic {} has invalid retention '{}' for {}; treating as forever", id, value, label);
                    }
                }
            }
        }
        List<TopicPolicy> result = new ArrayList<>();
        names.forEach((id, name) -> result.add(new TopicPolicy(id, name, Objects.requireNonNull(policies.get(id)))));
        result.sort(Comparator.comparingInt(TopicPolicy::id));
        return result;
    }

    private static @Nullable Outcome outcomeByLabel(String label) {
        for (Outcome outcome : Outcome.values()) {
            if (outcome.label().equals(label)) {
                return outcome;
            }
        }
        return null;
    }

    static @Nullable String taskRelkind(Connection connection, String schema) throws SQLException {
        try (PreparedStatement stmt = connection.prepareStatement("""
            SELECT c.relkind::text
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = ? AND c.relname = 'task'
            """)) {
            stmt.setString(1, schema);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static boolean relationExists(Connection connection, String schema, String table) throws SQLException {
        try (PreparedStatement stmt = connection.prepareStatement("""
            SELECT EXISTS (
                SELECT 1 FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = ? AND c.relname = ?
            )
            """)) {
            stmt.setString(1, schema);
            stmt.setString(2, table);
            try (ResultSet rs = stmt.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static Instant databaseNow(Connection connection) throws SQLException {
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT clock_timestamp()")) {
            rs.next();
            return Objects.requireNonNull(rs.getObject(1, OffsetDateTime.class)).toInstant();
        }
    }

    private static void applyScript(Connection connection, String sqlTemplate, String schema) throws SQLException {
        for (String stmt : SqlStatements.split(TaskSchema.render(sqlTemplate, schema))) {
            execute(connection, stmt);
        }
    }

    private static String setLockTimeout(Connection connection, String value) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
            "SELECT current_setting('lock_timeout'), set_config('lock_timeout', ?, false)")) {
            statement.setString(1, value);
            try (ResultSet resultSet = statement.executeQuery()) {
                resultSet.next();
                return resultSet.getString(1);
            }
        }
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
