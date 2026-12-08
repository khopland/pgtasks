package io.github.khopland.pgtasks.flow;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.pgtasks.postgres.ExtensionSchema;
import io.github.khopland.pgtasks.postgres.PostgresTaskStore;
import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/** The flow tables on Postgres: {@code flow_run} and {@code flow_event} in the store's schema. */
final class PostgresFlowStore implements FlowStore {

    /** The flow tables' SQL files, applied with the engine's schema mode at each start. */
    static final ExtensionSchema SCHEMA = ExtensionSchema.of("flow", PostgresFlowStore.class, "io/github/khopland/pgtasks/flow/db",
        List.of("V001__flow.sql"), List.of("flow_run", "flow_event", "flow_signal", "flow_state"));

    private static final String RUN_COLUMNS = "run_id, workflow, run_key, workflow_version, status, activation, input, output, error, "
        + "journal_len, waiting_for, wake_at, cancel_requested, deadline_at, parent_run_id, generation, created_at, updated_at, finished_at";
    private static final String EVENT_COLUMNS = "seq, ordinal, kind, name, result, result_type, error_type, error, attempts, started_at, finished_at";

    private final PostgresTaskStore store;
    private final String run;
    private final String event;
    private final String signal;
    private final String state;

    PostgresFlowStore(PostgresTaskStore store) {
        this.store = store;
        this.run = store.schema() + ".flow_run";
        this.event = store.schema() + ".flow_event";
        this.signal = store.schema() + ".flow_signal";
        this.state = store.schema() + ".flow_state";
    }

    @Override
    public void prepare() throws SQLException {
        SCHEMA.apply(store);
    }

    @Override
    public boolean insert(StoreTransaction transaction, NewRun added, Instant now) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("INSERT INTO " + run
            + " (workflow, run_key, workflow_version, status, input, input_type, deadline_at, parent_run_id, created_at, updated_at)"
            + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            + " ON CONFLICT (workflow, run_key) DO NOTHING")) {
            statement.setString(1, added.workflow());
            statement.setString(2, added.key());
            statement.setInt(3, added.version());
            statement.setString(4, RunStatus.PENDING.stored());
            statement.setString(5, added.input());
            statement.setString(6, added.inputType());
            setInstant(statement, 7, added.deadline());
            statement.setObject(8, added.parentRunId(), Types.BIGINT);
            statement.setTimestamp(9, Timestamp.from(now));
            statement.setTimestamp(10, Timestamp.from(now));
            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public Optional<RunView> find(StoreTransaction transaction, String workflow, String key) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT " + RUN_COLUMNS + " FROM " + run
            + " WHERE workflow = ? AND run_key = ?")) {
            statement.setString(1, workflow);
            statement.setString(2, key);
            return one(statement);
        }
    }

    @Override
    public Optional<RunView> find(StoreTransaction transaction, long runId) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT " + RUN_COLUMNS + " FROM " + run + " WHERE run_id = ?")) {
            statement.setLong(1, runId);
            return one(statement);
        }
    }

    @Override
    public List<RunView> runs(StoreTransaction transaction, RunQuery query, int limit) throws SQLException {
        StringBuilder sql = new StringBuilder("SELECT " + RUN_COLUMNS + " FROM " + run + " WHERE true");
        List<Object> values = new ArrayList<>();
        if (query.workflow() != null) {
            sql.append(" AND workflow = ?");
            values.add(query.workflow());
        }
        if (query.status() != null) {
            sql.append(" AND status = ?");
            values.add(query.status().stored());
        }
        if (query.beforeRunId() != null) {
            sql.append(" AND run_id < ?");
            values.add(query.beforeRunId());
        }
        sql.append(" ORDER BY run_id DESC LIMIT ?");
        values.add(limit);
        try (PreparedStatement statement = transaction.connection().prepareStatement(sql.toString())) {
            for (int i = 0; i < values.size(); i++) {
                statement.setObject(i + 1, values.get(i));
            }
            return all(statement);
        }
    }

    @Override
    public Optional<RunView> activate(StoreTransaction transaction, String workflow, String key, Set<RunStatus> from, Instant now)
        throws SQLException {
        Connection connection = transaction.connection();
        try (PreparedStatement statement = connection.prepareStatement("UPDATE " + run
            + " SET activation = activation + 1, status = ?, updated_at = ? WHERE workflow = ? AND run_key = ? AND status = ANY (?)"
            + " RETURNING " + RUN_COLUMNS)) {
            statement.setString(1, RunStatus.RUNNING.stored());
            statement.setTimestamp(2, Timestamp.from(now));
            statement.setString(3, workflow);
            statement.setString(4, key);
            statement.setArray(5, connection.createArrayOf("text", from.stream().map(RunStatus::stored).toArray()));
            return one(statement);
        }
    }

    @Override
    public List<EventView> journal(StoreTransaction transaction, long runId) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT " + EVENT_COLUMNS + " FROM " + event
            + " WHERE run_id = ? ORDER BY ordinal")) {
            statement.setLong(1, runId);
            List<EventView> events = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    events.add(new EventView(rows.getString(1), rows.getInt(2), rows.getString(3), rows.getString(4), rows.getString(5),
                        rows.getString(6), rows.getString(7), rows.getString(8), rows.getInt(9), instant(rows.getTimestamp(10)),
                        rows.getTimestamp(11).toInstant()));
                }
            }
            return events;
        }
    }

    @Override
    public boolean fence(StoreTransaction transaction, long runId, long activation) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT 1 FROM " + run
            + " WHERE run_id = ? AND activation = ? FOR NO KEY UPDATE")) {
            statement.setLong(1, runId);
            statement.setLong(2, activation);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    @Override
    public Appended append(StoreTransaction transaction, long runId, long activation, EventView added, boolean replace, Instant now)
        throws SQLException {
        // One round trip: the fenced update finds the run, the event is written only if it did, and
        // the run's cancel request comes back with it.
        String write = replace
            ? "UPDATE " + event + " SET (" + EVENT_COLUMNS + ") = (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) FROM fenced WHERE " + event
                + ".run_id = fenced.run_id AND " + event + ".seq = ? RETURNING 1"
            : "INSERT INTO " + event + " (run_id, " + EVENT_COLUMNS + ") SELECT run_id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM fenced RETURNING 1";
        try (PreparedStatement statement = transaction.connection().prepareStatement("WITH fenced AS (UPDATE " + run
            + " SET journal_len = journal_len + ?, updated_at = ? WHERE run_id = ? AND activation = ? RETURNING run_id, cancel_requested),"
            + " written AS (" + write + ") SELECT (SELECT count(*) FROM written), (SELECT cancel_requested FROM fenced)")) {
            statement.setInt(1, replace ? 0 : 1);
            statement.setTimestamp(2, Timestamp.from(now));
            statement.setLong(3, runId);
            statement.setLong(4, activation);
            statement.setString(5, added.seq());
            statement.setInt(6, added.ordinal());
            statement.setString(7, added.kind());
            statement.setString(8, added.name());
            statement.setString(9, added.result());
            statement.setString(10, added.resultType());
            statement.setString(11, added.errorType());
            statement.setString(12, added.error());
            statement.setInt(13, added.attempts());
            setInstant(statement, 14, added.startedAt());
            statement.setTimestamp(15, Timestamp.from(added.finishedAt()));
            if (replace) {
                statement.setString(16, added.seq());
            }
            try (ResultSet rows = statement.executeQuery()) {
                rows.next();
                if (rows.getLong(1) != 1) {
                    return Appended.FENCED;
                }
                return rows.getString(2) == null ? Appended.WRITTEN : Appended.CANCEL_REQUESTED;
            }
        }
    }

    @Override
    public boolean waiting(StoreTransaction transaction, long runId, long activation, String waitingFor, @Nullable Instant wakeAt, Instant now)
        throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("UPDATE " + run
            + " SET status = ?, waiting_for = ?, wake_at = ?, updated_at = ? WHERE run_id = ? AND activation = ?")) {
            statement.setString(1, RunStatus.WAITING.stored());
            statement.setString(2, waitingFor);
            setInstant(statement, 3, wakeAt);
            statement.setTimestamp(4, Timestamp.from(now));
            statement.setLong(5, runId);
            statement.setLong(6, activation);
            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public boolean signal(StoreTransaction transaction, String workflow, String key, String name, String payload, String payloadType,
        @Nullable String dedupKey, Instant now) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("INSERT INTO " + signal
            + " (run_id, name, payload, payload_type, dedup_key, sent_at) SELECT run_id, ?, ?, ?, ?, ? FROM " + run
            + " WHERE workflow = ? AND run_key = ? AND finished_at IS NULL ON CONFLICT (run_id, dedup_key) DO NOTHING")) {
            statement.setString(1, name);
            statement.setString(2, payload);
            statement.setString(3, payloadType);
            statement.setString(4, dedupKey);
            statement.setTimestamp(5, Timestamp.from(now));
            statement.setString(6, workflow);
            statement.setString(7, key);
            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public Optional<Signal> take(StoreTransaction transaction, long runId, String name, String seq) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("UPDATE " + signal + " SET consumed_seq = ?"
            + " WHERE signal_id = (SELECT signal_id FROM " + signal + " WHERE run_id = ? AND name = ? AND consumed_seq IS NULL"
            + " ORDER BY signal_id LIMIT 1 FOR UPDATE) RETURNING payload, payload_type")) {
            statement.setString(1, seq);
            statement.setLong(2, runId);
            statement.setString(3, name);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(new Signal(rows.getString(1), rows.getString(2))) : Optional.empty();
            }
        }
    }

    @Override
    public int pendingSignals(StoreTransaction transaction, long runId) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT count(*) FROM " + signal
            + " WHERE run_id = ? AND consumed_seq IS NULL")) {
            statement.setLong(1, runId);
            try (ResultSet rows = statement.executeQuery()) {
                rows.next();
                return rows.getInt(1);
            }
        }
    }

    @Override
    public boolean cancel(StoreTransaction transaction, String workflow, String key, String reason, Instant now) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("UPDATE " + run
            + " SET cancel_requested = coalesce(cancel_requested, ?), updated_at = ? WHERE workflow = ? AND run_key = ? AND finished_at IS NULL")) {
            statement.setString(1, reason);
            statement.setTimestamp(2, Timestamp.from(now));
            statement.setString(3, workflow);
            statement.setString(4, key);
            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public boolean settle(StoreTransaction transaction, long runId, long activation, RunStatus status, @Nullable String output,
        @Nullable String error, Instant now) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("UPDATE " + run
            + " SET status = ?, output = ?, error = ?, updated_at = ?, finished_at = ?, waiting_for = NULL, wake_at = NULL"
            + " WHERE run_id = ? AND activation = ?")) {
            statement.setString(1, status.stored());
            statement.setString(2, output);
            statement.setString(3, error);
            statement.setTimestamp(4, Timestamp.from(now));
            if (status.finished()) {
                statement.setTimestamp(5, Timestamp.from(now));
            } else {
                statement.setNull(5, Types.TIMESTAMP_WITH_TIMEZONE);
            }
            statement.setLong(6, runId);
            statement.setLong(7, activation);
            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public boolean adopt(StoreTransaction transaction, long runId, long parentRunId) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("UPDATE " + run
            + " SET parent_run_id = ? WHERE run_id = ? AND (parent_run_id IS NULL OR parent_run_id = ?)")) {
            statement.setLong(1, parentRunId);
            statement.setLong(2, runId);
            statement.setLong(3, parentRunId);
            return statement.executeUpdate() == 1;
        }
    }

    @Override
    public List<RunView> children(StoreTransaction transaction, long parentRunId) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT " + RUN_COLUMNS + " FROM " + run
            + " WHERE parent_run_id = ? AND finished_at IS NULL ORDER BY run_id")) {
            statement.setLong(1, parentRunId);
            return all(statement);
        }
    }

    @Override
    public boolean restart(StoreTransaction transaction, long runId, long activation, String input, Instant now) throws SQLException {
        Connection connection = transaction.connection();
        try (PreparedStatement statement = connection.prepareStatement("UPDATE " + run + " SET status = ?, input = ?, output = NULL, error = NULL,"
            + " journal_len = 0, waiting_for = NULL, wake_at = NULL, generation = generation + 1, updated_at = ? WHERE run_id = ? AND activation = ?")) {
            statement.setString(1, RunStatus.PENDING.stored());
            statement.setString(2, input);
            statement.setTimestamp(3, Timestamp.from(now));
            statement.setLong(4, runId);
            statement.setLong(5, activation);
            if (statement.executeUpdate() != 1) {
                return false;
            }
        }
        try (PreparedStatement statement = connection.prepareStatement("DELETE FROM " + event + " WHERE run_id = ?")) {
            statement.setLong(1, runId);
            statement.executeUpdate();
        }
        return true;
    }

    @Override
    public void publish(StoreTransaction transaction, long runId, String key, Value value, Instant now) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("INSERT INTO " + state
            + " (run_id, key, value, value_type, updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT (run_id, key)"
            + " DO UPDATE SET value = excluded.value, value_type = excluded.value_type, updated_at = excluded.updated_at")) {
            statement.setLong(1, runId);
            statement.setString(2, key);
            statement.setString(3, value.text());
            statement.setString(4, value.type());
            statement.setTimestamp(5, Timestamp.from(now));
            statement.executeUpdate();
        }
    }

    @Override
    public Optional<Value> state(StoreTransaction transaction, long runId, String key) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT value, value_type FROM " + state
            + " WHERE run_id = ? AND key = ?")) {
            statement.setLong(1, runId);
            statement.setString(2, key);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(new Value(rows.getString(1), rows.getString(2))) : Optional.empty();
            }
        }
    }

    @Override
    public List<StatusCount> counts(StoreTransaction transaction) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT workflow, status, count(*), min(updated_at) FROM "
            + run + " WHERE status <> ? GROUP BY workflow, status ORDER BY workflow, status")) {
            statement.setString(1, RunStatus.COMPLETED.stored());
            List<StatusCount> counts = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    counts.add(new StatusCount(rows.getString(1), RunStatus.ofStored(rows.getString(2)), rows.getLong(3),
                        rows.getTimestamp(4).toInstant()));
                }
            }
            return counts;
        }
    }

    @Override
    public List<HourCount> finished(StoreTransaction transaction, Set<String> workflows, Instant since) throws SQLException {
        // flow_run_finished_idx leads with the workflow: one range of it per workflow.
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT workflow, status, "
            + "floor(extract(epoch FROM finished_at) / 3600)::bigint AS hour, count(*) FROM " + run
            + " WHERE workflow = ANY (?) AND finished_at >= ? GROUP BY workflow, status, hour ORDER BY workflow, hour, status")) {
            statement.setArray(1, transaction.connection().createArrayOf("text", workflows.toArray()));
            statement.setTimestamp(2, Timestamp.from(since));
            List<HourCount> counts = new ArrayList<>();
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    counts.add(new HourCount(rows.getString(1), RunStatus.ofStored(rows.getString(2)), rows.getLong(3), rows.getLong(4)));
                }
            }
            return counts;
        }
    }

    @Override
    public int purge(StoreTransaction transaction, String workflow, Instant before, int limit) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("DELETE FROM " + run + " WHERE run_id IN (SELECT run_id FROM "
            + run + " WHERE workflow = ? AND finished_at < ? ORDER BY finished_at LIMIT ? FOR UPDATE SKIP LOCKED)")) {
            statement.setString(1, workflow);
            statement.setTimestamp(2, Timestamp.from(before));
            statement.setInt(3, limit);
            return statement.executeUpdate();
        }
    }

    @Override
    public Optional<RunView> terminate(StoreTransaction transaction, long runId, String reason, Instant now) throws SQLException {
        Optional<RunView> before = lockedUnfinished(transaction, runId);
        if (before.isEmpty()) {
            return before;
        }
        try (PreparedStatement statement = transaction.connection().prepareStatement("UPDATE " + run + " SET status = ?, activation = activation + 1,"
            + " output = NULL, error = ?, waiting_for = NULL, wake_at = NULL, updated_at = ?, finished_at = ? WHERE run_id = ?")) {
            statement.setString(1, RunStatus.TERMINATED.stored());
            statement.setString(2, reason);
            statement.setTimestamp(3, Timestamp.from(now));
            statement.setTimestamp(4, Timestamp.from(now));
            statement.setLong(5, runId);
            statement.executeUpdate();
        }
        return before;
    }

    private Optional<RunView> lockedUnfinished(StoreTransaction transaction, long runId) throws SQLException {
        try (PreparedStatement statement = transaction.connection().prepareStatement("SELECT " + RUN_COLUMNS + " FROM " + run
            + " WHERE run_id = ? AND finished_at IS NULL FOR UPDATE")) {
            statement.setLong(1, runId);
            return one(statement);
        }
    }

    @Override
    public Optional<RunView> reopen(StoreTransaction transaction, long runId, Set<RunStatus> from, Set<String> forget,
        @Nullable EventView replacing, Instant now) throws SQLException {
        Connection connection = transaction.connection();
        Optional<RunView> before;
        try (PreparedStatement statement = connection.prepareStatement("SELECT " + RUN_COLUMNS + " FROM " + run
            + " WHERE run_id = ? AND status = ANY (?) FOR UPDATE")) {
            statement.setLong(1, runId);
            statement.setArray(2, connection.createArrayOf("text", from.stream().map(RunStatus::stored).toArray()));
            before = one(statement);
        }
        if (before.isEmpty()) {
            return before;
        }
        try (PreparedStatement statement = connection.prepareStatement("DELETE FROM " + event + " WHERE run_id = ? AND seq = ANY (?)")) {
            statement.setLong(1, runId);
            statement.setArray(2, connection.createArrayOf("text", forget.toArray()));
            statement.executeUpdate();
        }
        if (replacing != null) {
            try (PreparedStatement statement = connection.prepareStatement("UPDATE " + event + " SET (" + EVENT_COLUMNS
                + ") = (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) WHERE run_id = ? AND seq = ?")) {
                statement.setString(1, replacing.seq());
                statement.setInt(2, replacing.ordinal());
                statement.setString(3, replacing.kind());
                statement.setString(4, replacing.name());
                statement.setString(5, replacing.result());
                statement.setString(6, replacing.resultType());
                statement.setString(7, replacing.errorType());
                statement.setString(8, replacing.error());
                statement.setInt(9, replacing.attempts());
                setInstant(statement, 10, replacing.startedAt());
                statement.setTimestamp(11, Timestamp.from(replacing.finishedAt()));
                statement.setLong(12, runId);
                statement.setString(13, replacing.seq());
                statement.executeUpdate();
            }
        }
        try (PreparedStatement statement = connection.prepareStatement("UPDATE " + run + " SET status = ?, activation = activation + 1,"
            + " output = NULL, error = NULL, waiting_for = NULL, wake_at = NULL, finished_at = NULL, updated_at = ?,"
            + " journal_len = (SELECT count(*) FROM " + event + " WHERE run_id = ?) WHERE run_id = ?")) {
            statement.setString(1, RunStatus.PENDING.stored());
            statement.setTimestamp(2, Timestamp.from(now));
            statement.setLong(3, runId);
            statement.setLong(4, runId);
            statement.executeUpdate();
        }
        return before;
    }

    private static Optional<RunView> one(PreparedStatement statement) throws SQLException {
        List<RunView> runs = all(statement);
        return runs.isEmpty() ? Optional.empty() : Optional.of(runs.getFirst());
    }

    private static List<RunView> all(PreparedStatement statement) throws SQLException {
        List<RunView> runs = new ArrayList<>();
        try (ResultSet rows = statement.executeQuery()) {
            while (rows.next()) {
                runs.add(new RunView(rows.getLong(1), rows.getString(2), rows.getString(3), rows.getInt(4), RunStatus.ofStored(rows.getString(5)),
                    rows.getLong(6), rows.getString(7), rows.getString(8), rows.getString(9), rows.getInt(10), rows.getString(11), instant(rows.getTimestamp(12)),
                    rows.getString(13), instant(rows.getTimestamp(14)), rows.getObject(15, Long.class), rows.getInt(16),
                    rows.getTimestamp(17).toInstant(), rows.getTimestamp(18).toInstant(), instant(rows.getTimestamp(19))));
            }
        }
        return runs;
    }

    private static void setInstant(PreparedStatement statement, int index, @Nullable Instant instant) throws SQLException {
        if (instant == null) {
            statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE);
        } else {
            statement.setTimestamp(index, Timestamp.from(instant));
        }
    }

    private static @Nullable Instant instant(@Nullable Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant();
    }
}
