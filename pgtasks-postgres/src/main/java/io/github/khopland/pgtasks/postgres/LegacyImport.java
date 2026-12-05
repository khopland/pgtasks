package io.github.khopland.pgtasks.postgres;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.pgtasks.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * Copies the tasks of a Task 1.x {@code TASK} table, in the same database, into the pgtasks
 * schema: the move from 1.x without losing what is queued. Stop every 1.x node for the topics
 * being moved first, apply the schema (start a 2.0 engine once, or {@link TaskSchema#migrate}),
 * optionally inspect the plan with {@link #preview}, then run it. It imports into
 * {@value TaskSchema#DEFAULT_SCHEMA} unless {@link Options#withSchema} names another.
 *
 * <pre>{@code
 * LegacyImport.Options options = LegacyImport.Options.defaults()
 *     .withTopics(Set.of("ASSESSMENT")::contains);
 * LegacyImport.Preview preview = LegacyImport.preview(dataSource, options);
 * LegacyImport.Report report = LegacyImport.run(dataSource, options);
 * }</pre>
 *
 * <ul>
 *   <li>Each selected 1.x topic ({@link Options#withTopics}) becomes a topic, its name lower-cased
 *       by default ({@link Options#withTopicNames}); names that aren't valid topic names, or that
 *       two selected topics would share, stop the import before anything is copied.</li>
 *   <li>READY, ACTIVE and EXPIRED tasks become ready, or delayed until their {@code SCHEDULED}
 *       time if it is still to come; SUSPENDED stay suspended; FAILED become dead letters, to
 *       revive or discard. In sequence order, so ordering by identifier carries on as it was.</li>
 *   <li>Finished tasks (SUCCEEDED, FILTERED, REDUNDANT, RECREATED) are copied only with
 *       {@link Options#withHistory()}, in {@code sequence}-ordered chunks of
 *       {@link Options#withHistoryBatchSize} rows per transaction, then kept as the topic's
 *       retention says.</li>
 *   <li>Naive {@code timestamp without time zone} columns ({@code CREATED}, {@code COMPLETED},
 *       {@code SCHEDULED}) are interpreted in {@link Options#withLegacyZone} (UTC by default);
 *       {@code timestamptz} columns are kept as they are.</li>
 *   <li>{@code INPUT} becomes the payload, as is, with no payload type: a topic of strings
 *       reads it directly, any other needs a codec that reads the 1.x format.
 *       {@code OUTPUT}, {@code REFERENCE} and {@code CREATED} come along.</li>
 * </ul>
 *
 * Each topic's unfinished tasks are copied in one transaction, followed by chunked history
 * transactions when requested. A topic that already has tasks in the pgtasks schema is skipped and
 * reported, so running it again does no harm. The 1.x table is only read.
 */
public final class LegacyImport {

    /** Default number of finished tasks copied per transaction when {@link Options#withHistory()} is enabled. */
    public static final int DEFAULT_HISTORY_BATCH_SIZE = 50_000;

    private static final Pattern TABLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");

    /** 1.x states by ordinal: ACTIVE 0, READY 1, EXPIRED 2, FAILED 3, SUSPENDED 4, FILTERED 5, SUCCEEDED 6, RECREATED 7, REDUNDANT 8. */
    @SuppressWarnings("InlineFormatString") // the statement reads better on its own than inside the method
    private static final String COPY_UNFINISHED = """
        WITH legacy AS MATERIALIZED (
            SELECT nextval('pgtasks.task_id_seq') AS id, l.*
            FROM (SELECT sequence, identifier, state::integer AS state, created, completed, input, reference, scheduled
                  FROM %1$s
                  WHERE topic = :legacy AND state::integer <= 4
                  ORDER BY sequence) l
        ),
        queued AS (
            INSERT INTO pgtasks.queue (
                task_id, topic_id, identifier, state, run_at, failures, first_failed_at,
                reference, payload, error, created_at
            )
            SELECT id, :topic::integer, identifier,
                   (CASE WHEN state = 3 THEN 'dead_letter'
                         WHEN state = 4 THEN 'suspended'
                         WHEN %4$s > now() THEN 'scheduled'
                         ELSE 'ready' END)::pgtasks.queue_state,
                   CASE WHEN state <= 2 AND %4$s > now() THEN %4$s END,
                   CASE WHEN state = 3 THEN 1 ELSE 0 END,
                   CASE WHEN state = 3 THEN coalesce(%3$s, %2$s) END,
                   reference, input,
                   CASE WHEN state = 3 THEN jsonb_build_object('message', 'Failed in Task 1.x, before the import', 'type', 'task1.failed') END,
                   %2$s
            FROM legacy
        )
        SELECT count(*) FROM legacy
        """;

    @SuppressWarnings("InlineFormatString") // the statement reads better on its own than inside the method
    private static final String COPY_HISTORY = """
        WITH legacy AS MATERIALIZED (
            SELECT nextval('pgtasks.task_id_seq') AS id, l.*
            FROM (SELECT sequence, identifier, state::integer AS state, created, completed, input, output, reference
                  FROM %1$s
                  WHERE topic = :legacy AND state::integer > 4 AND sequence > :last_seq
                  ORDER BY sequence
                  LIMIT :batch) l
        ),
        stored AS (
            INSERT INTO pgtasks.task (id, topic_id, identifier, reference, payload, created_at, outcome, completed_at, output, attempts, error)
            SELECT id, :topic::integer, identifier, reference, input, %2$s,
                   CASE state WHEN 5 THEN 'filtered' WHEN 6 THEN 'succeeded' WHEN 7 THEN 'redundant' WHEN 8 THEN 'redundant' END::pgtasks.task_outcome,
                   coalesce(%3$s, %2$s),
                   output, 0,
                   NULL::jsonb
            FROM legacy
        )
        SELECT count(*), max(sequence) FROM legacy
        """;

    private LegacyImport() {
    }

    /** What to copy, and how. Start from {@link #defaults()} and refine with the {@code with*} methods. */
    public static final class Options {

        private final String table;
        private final boolean history;
        private final Function<String, String> topicNames;
        private final String schema;
        private final Predicate<String> topics;
        private final ZoneId legacyZone;
        private final int historyBatchSize;

        private static boolean allTopics(String legacy) {
            return true;
        }

        private Options(
            String table,
            boolean history,
            Function<String, String> topicNames,
            String schema,
            Predicate<String> topics,
            ZoneId legacyZone,
            int historyBatchSize
        ) {
            this.table = Objects.requireNonNull(table, "table");
            this.history = history;
            this.topicNames = Objects.requireNonNull(topicNames, "topicNames");
            this.schema = schema;
            this.topics = Objects.requireNonNull(topics, "topics");
            this.legacyZone = Objects.requireNonNull(legacyZone, "legacyZone");
            if (!TABLE.matcher(table).matches()) {
                throw new IllegalArgumentException("Not a table name: '" + table + "'");
            }
            TaskSchema.validName(schema);
            if (historyBatchSize <= 0) {
                throw new IllegalArgumentException("historyBatchSize must be positive: " + historyBatchSize);
            }
            this.historyBatchSize = historyBatchSize;
        }

        /** The {@code task} table, unfinished tasks only, topic names lower-cased, into the {@value TaskSchema#DEFAULT_SCHEMA} schema. */
        public static Options defaults() {
            return new Options("task", false, LegacyImport::topicName, TaskSchema.DEFAULT_SCHEMA, Options::allTopics, ZoneOffset.UTC, DEFAULT_HISTORY_BATCH_SIZE);
        }

        /** The 1.x table name, {@code task} by default, optionally schema-qualified. */
        public String table() {
            return table;
        }

        /** Whether finished tasks are copied too. */
        public boolean history() {
            return history;
        }

        /** The topic name mapping for each 1.x topic. */
        public Function<String, String> topicNames() {
            return topicNames;
        }

        /** The pgtasks schema to import into, {@value TaskSchema#DEFAULT_SCHEMA} by default. */
        public String schema() {
            return schema;
        }

        /** Which 1.x topic names to include, all by default. */
        public Predicate<String> topics() {
            return topics;
        }

        /** The time zone used to interpret naive {@code timestamp without time zone} columns, UTC by default. */
        public ZoneId legacyZone() {
            return legacyZone;
        }

        /** How many finished tasks to copy per transaction when {@link #history()} is enabled. */
        public int historyBatchSize() {
            return historyBatchSize;
        }

        /** The 1.x table to read, if it isn't {@code task}, such as one in another schema. */
        public Options withTable(String table) {
            return new Options(table, history, topicNames, schema, topics, legacyZone, historyBatchSize);
        }

        /** Copies finished tasks too, as history. */
        public Options withHistory() {
            return new Options(table, true, topicNames, schema, topics, legacyZone, historyBatchSize);
        }

        /** How a 1.x topic name becomes a pgtasks one; by default {@link #topicName}. */
        public Options withTopicNames(Function<String, String> topicNames) {
            return new Options(table, history, topicNames, schema, topics, legacyZone, historyBatchSize);
        }

        /** The pgtasks schema to import into, as the engine's store names it. */
        public Options withSchema(String schema) {
            return new Options(table, history, topicNames, schema, topics, legacyZone, historyBatchSize);
        }

        /** Which 1.x topic names to include; by default every topic in the table. */
        public Options withTopics(Predicate<String> filter) {
            return new Options(table, history, topicNames, schema, filter, legacyZone, historyBatchSize);
        }

        /** The time zone used to interpret {@code timestamp without time zone} columns in the 1.x table; UTC by default. */
        public Options withLegacyZone(ZoneId zone) {
            return new Options(table, history, topicNames, schema, topics, zone, historyBatchSize);
        }

        /** How many finished tasks to copy per transaction when {@link #withHistory()} is enabled; {@value LegacyImport#DEFAULT_HISTORY_BATCH_SIZE} by default. */
        public Options withHistoryBatchSize(int batchSize) {
            return new Options(table, history, topicNames, schema, topics, legacyZone, batchSize);
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Options that
                && table.equals(that.table)
                && history == that.history
                && topicNames.equals(that.topicNames)
                && schema.equals(that.schema)
                && topics.equals(that.topics)
                && legacyZone.equals(that.legacyZone)
                && historyBatchSize == that.historyBatchSize;
        }

        @Override
        public int hashCode() {
            return Objects.hash(table, history, topicNames, schema, topics, legacyZone, historyBatchSize);
        }

        @Override
        public String toString() {
            return "Options[table=" + table + ", history=" + history + ", schema=" + schema + ", legacyZone=" + legacyZone
                + ", historyBatchSize=" + historyBatchSize + "]";
        }
    }

    /**
     * What was copied, by topic.
     *
     * @param unfinished ready, delayed, suspended and dead-lettered tasks copied, by new topic name
     * @param finished   finished tasks copied as history, by new topic name
     * @param skipped    topics left out because they already had tasks
     */
    public record Report(Map<String, Long> unfinished, Map<String, Long> finished, List<String> skipped) {

        /** Every task copied, unfinished and finished. */
        public long total() {
            return unfinished.values().stream().mapToLong(Long::longValue).sum() + finished.values().stream().mapToLong(Long::longValue).sum();
        }
    }

    /**
     * What {@link #preview} found for one 1.x topic that would be imported.
     *
     * @param legacyName the topic name in the 1.x table
     * @param targetName the pgtasks topic name it maps to
     * @param unfinished ready, delayed, suspended and dead-lettered tasks in the 1.x table
     * @param finished   finished tasks in the 1.x table (copied when {@link Options#withHistory()} is set)
     */
    public record TopicPreview(String legacyName, String targetName, long unfinished, long finished) {

        public TopicPreview {
            Objects.requireNonNull(legacyName, "legacyName");
            Objects.requireNonNull(targetName, "targetName");
        }
    }

    /**
     * Dry-run summary from {@link #preview}, without creating topics or writing any rows.
     *
     * @param topics  topics that would be imported, keyed by target topic name
     * @param skipped target topic names that already have tasks and would be skipped
     */
    public record Preview(Map<String, TopicPreview> topics, List<String> skipped) {

        public Preview {
            Objects.requireNonNull(topics, "topics");
            Objects.requireNonNull(skipped, "skipped");
            topics = Collections.unmodifiableMap(new LinkedHashMap<>(topics));
            skipped = List.copyOf(skipped);
        }

        /** Total unfinished tasks across all topics that would be imported. */
        public long totalUnfinished() {
            return topics.values().stream().mapToLong(TopicPreview::unfinished).sum();
        }

        /** Total finished tasks across all topics that would be imported. */
        public long totalFinished() {
            return topics.values().stream().mapToLong(TopicPreview::finished).sum();
        }
    }

    /** The default topic name: lower case, with characters a topic name can't have replaced by '-'. */
    public static String topicName(String legacy) {
        String name = legacy.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9._-]", "-");
        return name.isEmpty() || !Character.isLetterOrDigit(name.charAt(0)) ? "t" + name : name;
    }

    /**
     * Validates topic mappings and counts unfinished and finished tasks per selected topic without
     * creating topics or writing any rows.
     */
    public static Preview preview(DataSource dataSource, Options options) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(options, "options");
        Map<String, Counts> counts = new LinkedHashMap<>();
        try (Connection connection = dataSource.getConnection()) {
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT topic, count(*) FILTER (WHERE state::integer <= 4), count(*) FILTER (WHERE state::integer > 4) "
                        + "FROM " + options.table() + " GROUP BY topic ORDER BY topic");
                 ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    counts.put(result.getString(1), new Counts(result.getLong(2), result.getLong(3)));
                }
            }
            Map<String, String> selected = mapTopics(counts.keySet(), options);
            Map<String, TopicPreview> previewTopics = new LinkedHashMap<>();
            List<String> skipped = new ArrayList<>();
            for (Map.Entry<String, String> entry : selected.entrySet()) {
                String legacy = entry.getKey();
                String target = entry.getValue();
                if (hasTasksByName(connection, options.schema(), target)) {
                    skipped.add(target);
                    continue;
                }
                Counts topicCounts = Objects.requireNonNull(counts.get(legacy));
                previewTopics.put(target, new TopicPreview(legacy, target, topicCounts.unfinished(), topicCounts.finished()));
            }
            return new Preview(previewTopics, skipped);
        }
    }

    /**
     * Copies the selected 1.x tasks into the pgtasks schema, which must exist: unfinished tasks in
     * one transaction per topic, and finished tasks (when {@link Options#withHistory()} is set) in
     * {@code sequence}-ordered chunks afterwards. Topics that already have tasks are skipped, so
     * running it again copies nothing twice.
     */
    public static Report run(DataSource dataSource, Options options) throws SQLException {
        Objects.requireNonNull(dataSource, "dataSource");
        Objects.requireNonNull(options, "options");
        Map<String, String> topics = topics(dataSource, options);
        TimestampColumns columns = timestampColumns(dataSource, options.table());
        String zone = postgresZone(options.legacyZone());
        Map<String, Long> unfinished = new LinkedHashMap<>(), finished = new LinkedHashMap<>();
        List<String> skipped = new ArrayList<>();
        NamedSql copyUnfinished = NamedSql.parse(TaskSchema.qualify(COPY_UNFINISHED, options.schema())
            .formatted(options.table(), columns.created(), columns.completed(), columns.scheduled()));
        NamedSql copyHistory = options.history()
            ? NamedSql.parse(TaskSchema.qualify(COPY_HISTORY, options.schema())
                .formatted(options.table(), columns.created(), columns.completed()))
            : null;
        for (Map.Entry<String, String> topic : topics.entrySet()) {
            String legacyName = topic.getKey();
            String targetName = topic.getValue();
            int id;
            long unfinishedCount;
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                try {
                    id = topicId(connection, options.schema(), targetName);
                    if (hasTasks(connection, options.schema(), id)) {
                        skipped.add(targetName);
                        connection.rollback();
                        continue;
                    }
                    try (PreparedStatement statement = copyUnfinished.prepare(connection, NamedSql.parameters()
                            .set("legacy", legacyName).set("topic", id).set("zone", zone));
                         ResultSet counts = statement.executeQuery()) {
                        counts.next();
                        unfinishedCount = counts.getLong(1);
                    }
                    connection.commit();
                } catch (SQLException | RuntimeException e) {
                    connection.rollback();
                    throw e;
                }
            }
            unfinished.put(targetName, unfinishedCount);
            long finishedCount = 0;
            if (copyHistory != null) {
                finishedCount = copyHistoryInChunks(dataSource, copyHistory, legacyName, id, zone, options.historyBatchSize());
            }
            finished.put(targetName, finishedCount);
        }
        return new Report(Map.copyOf(unfinished), Map.copyOf(finished), List.copyOf(skipped));
    }

    private static long copyHistoryInChunks(DataSource dataSource, NamedSql copyHistory, String legacyName, int topicId,
                                            String zone, int batchSize) throws SQLException {
        long total = 0;
        long lastSequence = Long.MIN_VALUE;
        while (true) {
            long copied;
            long maxSequence;
            try (Connection connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                try {
                    try (PreparedStatement statement = copyHistory.prepare(connection, NamedSql.parameters()
                            .set("legacy", legacyName)
                            .set("topic", topicId)
                            .set("last_seq", lastSequence)
                            .set("batch", batchSize)
                            .set("zone", zone));
                         ResultSet counts = statement.executeQuery()) {
                        counts.next();
                        copied = counts.getLong(1);
                        maxSequence = counts.getLong(2);
                    }
                    connection.commit();
                } catch (SQLException | RuntimeException e) {
                    connection.rollback();
                    throw e;
                }
            }
            total += copied;
            if (copied < batchSize) {
                return total;
            }
            lastSequence = maxSequence;
        }
    }

    /** 1.x topic to topic name, filtered and checked before anything is copied. */
    private static Map<String, String> topics(DataSource dataSource, Options options) throws SQLException {
        List<String> legacyTopics = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT DISTINCT topic FROM " + options.table() + " ORDER BY topic");
             ResultSet result = statement.executeQuery()) {
            while (result.next()) {
                legacyTopics.add(result.getString(1));
            }
        }
        return mapTopics(legacyTopics, options);
    }

    private static Map<String, String> mapTopics(Collection<String> legacyTopics, Options options) {
        Map<String, String> topics = new LinkedHashMap<>();
        Map<String, String> byName = new LinkedHashMap<>();
        List<String> problems = new ArrayList<>();
        for (String legacy : legacyTopics) {
            if (!options.topics().test(legacy)) {
                continue;
            }
            String name = options.topicNames().apply(legacy);
            try {
                TopicRef.of(name, Object.class);
            } catch (IllegalArgumentException e) {
                problems.add(legacy + ": " + e.getMessage());
                continue;
            }
            String other = byName.putIfAbsent(name, legacy);
            if (other != null) {
                problems.add(legacy + " and " + other + " would both become topic " + name);
            }
            topics.put(legacy, name);
        }
        if (!problems.isEmpty()) {
            throw new IllegalArgumentException("Can't import the 1.x topics as they are named; give Options.withTopicNames(...) a mapping:\n - "
                + String.join("\n - ", problems));
        }
        return topics;
    }

    private static TimestampColumns timestampColumns(DataSource dataSource, String table) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement("SELECT created, completed, scheduled FROM " + table + " WHERE false");
             ResultSet result = statement.executeQuery()) {
            ResultSetMetaData meta = result.getMetaData();
            return new TimestampColumns(
                isTimestampWithZone(meta.getColumnTypeName(1)),
                isTimestampWithZone(meta.getColumnTypeName(2)),
                isTimestampWithZone(meta.getColumnTypeName(3))
            );
        }
    }

    private static boolean isTimestampWithZone(String typeName) {
        return "timestamptz".equalsIgnoreCase(typeName) || "timestamp with time zone".equalsIgnoreCase(typeName);
    }

    /**
     * Formats a {@link ZoneId} for PostgreSQL's {@code AT TIME ZONE}. IANA names such as
     * {@code Europe/Oslo} pass through; fixed offsets are negated because PostgreSQL's
     * {@code AT TIME ZONE} uses POSIX signs (positive west of UTC) for offset strings.
     */
    private static String postgresZone(ZoneId zone) {
        ZoneId normalized = zone.normalized();
        if (normalized instanceof ZoneOffset offset) {
            return offset.equals(ZoneOffset.UTC) ? "UTC" : ZoneOffset.ofTotalSeconds(-offset.getTotalSeconds()).getId();
        }
        return zone.getId();
    }

    private static int topicId(Connection connection, String schema, String name) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT " + schema + ".create_topic(?)")) {
            statement.setString(1, name);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getInt(1);
            }
        }
    }

    private static boolean hasTasks(Connection connection, String schema, int topicId) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM " + schema + ".queue WHERE topic_id = ?) OR EXISTS (SELECT 1 FROM " + schema + ".task WHERE topic_id = ?)")) {
            statement.setInt(1, topicId);
            statement.setInt(2, topicId);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getBoolean(1);
            }
        }
    }

    private static boolean hasTasksByName(Connection connection, String schema, String topicName) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM " + schema + ".queue q JOIN " + schema + ".topic tp ON tp.id = q.topic_id WHERE tp.name = ?) "
                    + "OR EXISTS (SELECT 1 FROM " + schema + ".task t JOIN " + schema + ".topic tp ON tp.id = t.topic_id WHERE tp.name = ?)")) {
            statement.setString(1, topicName);
            statement.setString(2, topicName);
            try (ResultSet result = statement.executeQuery()) {
                result.next();
                return result.getBoolean(1);
            }
        }
    }

    private record Counts(long unfinished, long finished) {
    }

    private record TimestampColumns(boolean createdWithZone, boolean completedWithZone, boolean scheduledWithZone) {

        String created() {
            return expression("created", createdWithZone);
        }

        String completed() {
            return expression("completed", completedWithZone);
        }

        String scheduled() {
            return expression("scheduled", scheduledWithZone);
        }

        private static String expression(String column, boolean withZone) {
            return withZone ? column : "(" + column + " AT TIME ZONE :zone::text)";
        }
    }
}
