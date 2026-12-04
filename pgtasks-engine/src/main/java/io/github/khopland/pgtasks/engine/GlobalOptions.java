package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.time.Period;
import java.util.function.Consumer;

import io.github.khopland.pgtasks.Outcome;

/** Settings shared by every module. */
public interface GlobalOptions {

    /**
     * How often this node records that it is alive (15 s by default), and how long a node may stay
     * silent before another requeues its tasks (10 minutes). {@link TaskEngineBuilder#heartbeat}
     * overrides them per environment.
     */
    GlobalOptions heartbeat(Duration interval, Duration expiry);

    /**
     * Node-wide cap on batches claiming or completing at once, each on a connection of its own.
     * By default half the pool's size when the pool says (HikariCP does), at most 8.
     */
    GlobalOptions maxInFlightBatches(int batches);

    /** Defaults for every topic, below each module's own defaults. */
    GlobalOptions defaults(Consumer<TopicOptions> defaults);

    /** What the housekeeping does, and how often. */
    GlobalOptions housekeeping(Consumer<HousekeepingOptions> housekeeping);

    /** The housekeeping's settings, for every topic; a topic's own retention wins over these. */
    interface HousekeepingOptions {

        /** How long finished tasks with this outcome are kept, counted from completion. */
        HousekeepingOptions retain(Outcome outcome, Period period);

        /** Keeps finished tasks with this outcome for good. */
        HousekeepingOptions retainForever(Outcome outcome);

        /**
         * Drops finished tasks instead of keeping history for every topic: sets retention of
         * {@link Outcome#SUCCEEDED}, {@link Outcome#FILTERED}, {@link Outcome#REDUNDANT} and
         * {@link Outcome#RECREATED} to {@link Period#ZERO}, leaving {@link Outcome#FAILED} and
         * {@link Outcome#CANCELLED} unchanged. Failed and dead-lettered tasks are never
         * auto-deleted on completion.
         */
        default HousekeepingOptions ephemeral() {
            return retain(Outcome.SUCCEEDED, Period.ZERO)
                .retain(Outcome.FILTERED, Period.ZERO)
                .retain(Outcome.REDUNDANT, Period.ZERO)
                .retain(Outcome.RECREATED, Period.ZERO);
        }

        /** How often delayed and retrying tasks whose time has come become ready; 1 s by default. */
        HousekeepingOptions promoteEvery(Duration interval);

        /** How often the leader takes the queue counts the metrics and the endpoint read; a minute by default. */
        HousekeepingOptions snapshotCountsEvery(Duration interval);

        /** How often finished tasks past their retention are deleted. */
        HousekeepingOptions purgeEvery(Duration interval);

        /**
         * A task whose node dies under it waits {@code backoff} before it runs again, twice as
         * long the next time, and the {@code deadLetterAt}-th time it is dead-lettered, whatever
         * its retry policy. By default 30 s and the third time.
         */
        HousekeepingOptions expiries(int deadLetterAt, Duration backoff);
    }
}
