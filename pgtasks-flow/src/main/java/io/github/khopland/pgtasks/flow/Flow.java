package io.github.khopland.pgtasks.flow;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;

import org.jspecify.annotations.Nullable;

/**
 * What a {@link Workflow} does its work through, valid only inside its {@code run} and on the
 * thread that called it. Each call takes the next place in the run's journal: the first time it
 * runs, it does its work and journals the result; on later activations it returns what was
 * journaled, without doing the work again. So the code must make the same calls in the same order
 * each time; a call that doesn't match the journal throws {@link NonDeterminismException}.
 *
 * <p>Three kinds of step, by what they promise:
 *
 * <ul>
 *   <li>{@link #step}: work run at least once; its result is journaled once.
 *   <li>{@link #call}: an external call, given an idempotency key that is the same on every
 *       attempt and activation, to send along so the other end does it once.
 *   <li>{@link #transact}: JDBC work in the transaction that journals it, so its writes commit
 *       exactly once, with the checkpoint, or not at all. Needs a store with a connection: Postgres.
 * </ul>
 *
 * <p>A step that throws is tried again by its {@link StepOptions}; after the last attempt, its
 * failure is journaled and thrown into the workflow as {@link StepFailedException}, which the
 * workflow may catch. Results are encoded with the engine's codecs and decoded by their class, so
 * return a type that decodes to what was encoded (a record, not a {@code List<Record>}): what a step
 * returns is what it will return on replay.
 *
 * <p>A workflow waits with {@link #sleep}, {@link #sleepUntil} and {@link #await}: the activation
 * ends, no thread is held, and a later one, on any node, goes on from there once the time comes or
 * the signal arrives. A step whose next attempt is more than 5 s off waits the same way.
 *
 * <p>Once the run is cancelled ({@link Flows#cancel}) or past its deadline, the first call that
 * would do new work throws {@link CancelledException}, and so does every call after it.
 *
 * <p>Composition: {@link #child} runs another workflow as a child run and waits for it;
 * {@link #all} and {@link #any} run branches in parallel, each on a virtual thread of its own with
 * its own part of the journal; {@link #onFailure} registers a compensation that runs, as a step, if
 * the workflow fails or is cancelled after it; {@link #continueAsNew} starts the run over with a
 * new input and an empty journal; {@link #version} lets code change under runs in flight; and
 * {@link #publish} keeps a value for {@link RunHandle#query}.
 */
public interface Flow {

    /** The workflow's name. */
    String workflow();

    /** The key the run was started with. */
    String runKey();

    /** The run's id. */
    long runId();

    /** Which activation of the run this is, from 1. */
    long activation();

    /** Runs work once and journals its result; see {@link Flow}. */
    <R extends @Nullable Object> R step(String name, Step<R> work);

    /** Like {@link #step(String, Step)}, with these options. */
    <R extends @Nullable Object> R step(String name, StepOptions options, Step<R> work);

    /**
     * Runs an external call with an idempotency key, {@code <workflow>/<run key>/<seq>}, the same on
     * every attempt and activation.
     */
    <R extends @Nullable Object> R call(String name, Call<R> work);

    /** Like {@link #call(String, Call)}, with these options. */
    <R extends @Nullable Object> R call(String name, StepOptions options, Call<R> work);

    /**
     * Runs JDBC work in the transaction that journals it: its writes and the checkpoint commit
     * together, once, or not at all. The connection is the store's: Postgres. Don't commit or
     * roll it back.
     */
    <R extends @Nullable Object> R transact(String name, Transactional<R> work);

    /** Like {@link #transact(String, Transactional)}, with these options. */
    <R extends @Nullable Object> R transact(String name, StepOptions options, Transactional<R> work);

    /** The time, by the store's clock, journaled: the same on replay. */
    Instant now();

    /** A random number generator seeded from a journaled seed: the same numbers on replay. */
    Random random();

    /** A random UUID, journaled: the same on replay. */
    UUID uuid();

    /**
     * Waits this long, measured from the first time the call is made: the run waits without
     * holding a thread, and goes on after it on any node.
     */
    void sleep(Duration duration);

    /** Waits until this time, by the store's clock; see {@link #sleep}. */
    void sleepUntil(Instant time);

    /**
     * Waits for the signal and returns its payload: the oldest one the run was sent and no await
     * has consumed yet, which may have arrived before the call, even before the run's first
     * activation. Signals are sent with {@link Flows#signal}.
     */
    <T> T await(SignalRef<T> signal);

    /**
     * Like {@link #await(SignalRef)}, but gives up after this long, measured from the first time the
     * call is made: empty then.
     */
    <T> Optional<T> await(SignalRef<T> signal, Duration timeout);

    /**
     * Starts a run of another workflow as this run's child, with this key, and returns a handle to
     * await it with. The child starts in the checkpoint's transaction, so once; a key that has a
     * run already gives that run, which becomes the child if it has no parent. When this run ends
     * failed or cancelled, its unfinished children are cancelled.
     *
     * @throws IllegalArgumentException if the workflow isn't registered on this node
     */
    <I, O> ChildHandle<O> startChild(WorkflowRef<I, O> workflow, String key, I input);

    /**
     * Runs another workflow as a child and waits for its output: {@link #startChild} and
     * {@link ChildHandle#result()}.
     *
     * @throws ChildFailedException if the child ended without completing
     */
    default <I, O> @Nullable O child(WorkflowRef<I, O> workflow, String key, I input) {
        return startChild(workflow, key, input).result();
    }

    /**
     * Runs the branches in parallel and returns their results, in the order of the branches. Each
     * branch runs on a virtual thread of its own and may use this {@code Flow} there; its calls are
     * journaled under the branch, so replay doesn't depend on which finished first. If a branch
     * throws, the first by order is thrown once all have ended; if one waits, the run waits.
     */
    <R extends @Nullable Object> List<R> all(List<Branch<R>> branches) throws Exception;

    /**
     * Runs the branches in parallel and returns the result of the first to return: journaled, so
     * the same on replay. The others are stopped at their next call. If every branch throws, the
     * first by order is thrown; if none returned and one waits, the run waits.
     */
    <R extends @Nullable Object> R any(List<Branch<R>> branches) throws Exception;

    /**
     * Registers a compensation, to run if the workflow later throws or the run is cancelled:
     * compensations run as steps named {@code undo <name>}, last registered first, then the run
     * ends {@link RunStatus#FAILED} or {@link RunStatus#CANCELLED}. One that fails after its
     * retries leaves the run {@link RunStatus#COMPENSATION_FAILED}.
     */
    void onFailure(String name, Step<?> compensation);

    /** Like {@link #onFailure(String, Step)}, with these options for the compensation's step. */
    void onFailure(String name, StepOptions options, Step<?> compensation);

    /**
     * Ends this run's journal and starts the run over with a new input, keeping its key, signals
     * and published values: for a run that would otherwise journal without end, such as one that
     * loops on a schedule. Never returns. Runs are limited to {@value #MAX_JOURNAL} journal events.
     */
    void continueAsNew(Object input);

    /**
     * Which version of a change this run takes, for changing code under runs in flight: a run
     * that reaches the call for the first time journals {@code current}; one that journaled a
     * version returns it; one that started before the call existed returns
     * {@link #DEFAULT_VERSION}.
     *
     * <pre>{@code
     * if (flow.version("fraud-check", Flow.DEFAULT_VERSION, 1) >= 1) {
     *     flow.step("fraud check", () -> fraud.check(order));
     * }
     * }</pre>
     *
     * @throws NonDeterminismException if the run's version is below {@code minSupported}: this code
     *                                 dropped the branch it took
     */
    int version(String changeId, int minSupported, int current);

    /**
     * Keeps a value under a key for {@link RunHandle#query}, in place of the one before:
     * journaled, so written once.
     */
    void publish(String key, Object value);

    /** What {@link #version} returns for a run that started before the call existed. */
    int DEFAULT_VERSION = 0;

    /** How many events a run's journal may hold; past 80 % a warning is logged. */
    int MAX_JOURNAL = 10_000;

    /** A branch of {@link #all} or {@link #any}. */
    @FunctionalInterface
    interface Branch<R extends @Nullable Object> {
        /** Runs the branch, using the workflow's {@code Flow}. */
        R run() throws Exception;
    }

    /** Work run by {@link #step}. */
    @FunctionalInterface
    interface Step<R extends @Nullable Object> {
        /** Does the work. */
        R run() throws Exception;
    }

    /** An external call run by {@link #call}. */
    @FunctionalInterface
    interface Call<R extends @Nullable Object> {
        /** Makes the call, sending the key along for the other end to deduplicate with. */
        R run(String idempotencyKey) throws Exception;
    }

    /** JDBC work run by {@link #transact}. */
    @FunctionalInterface
    interface Transactional<R extends @Nullable Object> {
        /** Does the work on the checkpoint's connection; don't commit or roll it back. */
        R run(Connection connection) throws Exception;
    }
}
