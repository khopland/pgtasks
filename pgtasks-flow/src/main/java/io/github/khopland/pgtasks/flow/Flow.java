package io.github.khopland.pgtasks.flow;

import java.sql.Connection;
import java.time.Instant;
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
