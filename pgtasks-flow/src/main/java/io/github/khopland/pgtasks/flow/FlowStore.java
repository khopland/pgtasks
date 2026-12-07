package io.github.khopland.pgtasks.flow;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.pgtasks.spi.StoreTransaction;

import org.jspecify.annotations.Nullable;

/**
 * The flow tables on one store: runs and their journals. Asked for as a store capability, so every
 * engine on a store gets the same one. Every method works in the transaction it is given, and its
 * writes commit or roll back with it.
 */
interface FlowStore {

    /** Makes ready what the tables need, such as applying the schema; called at each engine start. */
    void prepare() throws SQLException;

    /** A new run, unless one with its workflow and key exists: whether it was added. */
    boolean insert(StoreTransaction transaction, NewRun run, Instant now) throws SQLException;

    /** The run with this workflow and key. */
    Optional<RunView> find(StoreTransaction transaction, String workflow, String key) throws SQLException;

    /** The run with this id. */
    Optional<RunView> find(StoreTransaction transaction, long runId) throws SQLException;

    /** Runs that match, newest first. */
    List<RunView> runs(StoreTransaction transaction, RunQuery query, int limit) throws SQLException;

    /**
     * Starts the next activation of a run in one of these statuses: raises its activation, makes it
     * {@link RunStatus#RUNNING}, and returns it as it is now. Empty if there's no such run.
     */
    Optional<RunView> activate(StoreTransaction transaction, String workflow, String key, Set<RunStatus> from, Instant now)
        throws SQLException;

    /** The run's journal, in seq order. */
    List<EventView> journal(StoreTransaction transaction, long runId) throws SQLException;

    /**
     * Locks the run for this activation, for work that must commit with its checkpoint: false if a
     * later activation has started, and then nothing may be written.
     */
    boolean fence(StoreTransaction transaction, long runId, long activation) throws SQLException;

    /** Journals an event, if the run is still at this activation: false, writing nothing, if not. */
    boolean append(StoreTransaction transaction, long runId, long activation, EventView event, Instant now) throws SQLException;

    /**
     * Moves the run to a status, with its output or error, if it is still at this activation: false,
     * writing nothing, if not. A finished status sets when it finished.
     */
    boolean settle(StoreTransaction transaction, long runId, long activation, RunStatus status, @Nullable String output,
        @Nullable String error, Instant now) throws SQLException;

    /** What {@link #insert} adds. */
    record NewRun(String workflow, String key, int version, @Nullable String input, @Nullable String inputType) {
    }
}
