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

    /**
     * Journals an event, if the run is still at this activation: {@link Appended#FENCED}, writing
     * nothing, if not. With {@code replace}, it takes the place of the event at its seq, one that
     * marked a wait there (a pending await, a step's next attempt); otherwise the seq is new.
     */
    Appended append(StoreTransaction transaction, long runId, long activation, EventView event, boolean replace, Instant now)
        throws SQLException;

    /** What {@link #append} did. */
    enum Appended {
        /** Journaled. */
        WRITTEN,
        /** Journaled, and the run has been asked to stop: its next call throws. */
        CANCEL_REQUESTED,
        /** Not journaled: a later activation has the run. */
        FENCED
    }

    /**
     * Makes the run {@link RunStatus#WAITING} for this, until this time if any, if it is still at
     * this activation: false, writing nothing, if not.
     */
    boolean waiting(StoreTransaction transaction, long runId, long activation, String waitingFor, @Nullable Instant wakeAt, Instant now)
        throws SQLException;

    /**
     * Keeps a signal for the unfinished run with this workflow and key: false if there's no such
     * run, or it has a signal with this dedup key already.
     */
    boolean signal(StoreTransaction transaction, String workflow, String key, String name, String payload, String payloadType,
        @Nullable String dedupKey, Instant now) throws SQLException;

    /** Consumes the run's oldest signal of this name not yet consumed, for the await at this seq. */
    Optional<Signal> take(StoreTransaction transaction, long runId, String name, String seq) throws SQLException;

    /** How many signals the run has that no await consumed yet. */
    int pendingSignals(StoreTransaction transaction, long runId) throws SQLException;

    /**
     * Asks the unfinished run with this workflow and key to stop, unless it was asked already:
     * false if there's no such run.
     */
    boolean cancel(StoreTransaction transaction, String workflow, String key, String reason, Instant now) throws SQLException;

    /**
     * Moves the run to a status, with its output or error, if it is still at this activation: false,
     * writing nothing, if not. A finished status sets when it finished. It waits for nothing then.
     */
    boolean settle(StoreTransaction transaction, long runId, long activation, RunStatus status, @Nullable String output,
        @Nullable String error, Instant now) throws SQLException;

    /** How many runs of each workflow are in each status but completed, and when the longest-waiting changed last. */
    List<StatusCount> counts(StoreTransaction transaction) throws SQLException;

    /**
     * How many runs of these workflows finished at or after a time, by status and the hour they
     * finished in: whole hours since the epoch, so the same in every time zone.
     */
    List<HourCount> finished(StoreTransaction transaction, Set<String> workflows, Instant since) throws SQLException;

    /** Deletes up to {@code limit} runs of the workflow that finished before this time, with their journals: how many. */
    int purge(StoreTransaction transaction, String workflow, Instant before, int limit) throws SQLException;

    /**
     * Ends an unfinished run {@link RunStatus#TERMINATED}, fencing out an activation that runs it:
     * the run as it was before, or empty if there's no unfinished run with this id.
     */
    Optional<RunView> terminate(StoreTransaction transaction, long runId, String reason, Instant now) throws SQLException;

    /**
     * Opens a run in one of these statuses again, to run from its journal: forgets the events at
     * these seqs, puts {@code replacing} in place of the one at its seq if given, makes it
     * {@link RunStatus#PENDING} with no output or error, and fences out the activation before.
     * The run as it was before, or empty if it isn't in one of the statuses.
     */
    Optional<RunView> reopen(StoreTransaction transaction, long runId, Set<RunStatus> from, Set<String> forget, @Nullable EventView replacing,
        Instant now) throws SQLException;

    /** How many runs of a workflow are in a status. */
    record StatusCount(String workflow, RunStatus status, long runs, Instant oldest) {
    }

    /** How many runs of a workflow finished in a status in an hour, counted in hours since the epoch. */
    record HourCount(String workflow, RunStatus status, long hour, long runs) {
    }

    /** What {@link #insert} adds. */
    record NewRun(String workflow, String key, int version, @Nullable String input, @Nullable String inputType, @Nullable Instant deadline,
        @Nullable Long parentRunId) {
    }

    /** A value as stored: its encoding and the class it was encoded from. */
    record Value(String text, String type) {
    }

    /** Makes a run with no parent the child of this one: false if it has another parent already. */
    boolean adopt(StoreTransaction transaction, long runId, long parentRunId) throws SQLException;

    /** The unfinished children of a run. */
    List<RunView> children(StoreTransaction transaction, long parentRunId) throws SQLException;

    /**
     * Starts the run over with a new input, if it is still at this activation: its journal cleared,
     * its generation raised, {@link RunStatus#PENDING}. False, writing nothing, if not.
     */
    boolean restart(StoreTransaction transaction, long runId, long activation, String input, Instant now) throws SQLException;

    /** Keeps a value the run published under a key, in place of the one before. */
    void publish(StoreTransaction transaction, long runId, String key, Value value, Instant now) throws SQLException;

    /** The value the run last published under a key. */
    Optional<Value> state(StoreTransaction transaction, long runId, String key) throws SQLException;

    /** A signal as an await consumes it: its payload, encoded, and the class it was encoded from. */
    record Signal(String payload, String payloadType) {
    }
}
