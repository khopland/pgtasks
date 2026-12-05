package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.function.Consumer;

import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;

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

    /**
     * Maximum encoded payload length in characters allowed on any push, coalesce, or merge;
     * {@code 0} (the default) imposes no limit. Setting a guardrail (for example 262,144) prevents
     * oversized payloads from bloating the hot queue table.
     */
    default GlobalOptions maxPayloadLength(int characters) {
        throw new UnsupportedOperationException("maxPayloadLength is implemented by the engine");
    }

    /** Defaults for every topic, below each module's own defaults. */
    GlobalOptions defaults(Consumer<TopicOptions> defaults);

    /** What the housekeeping does, and how often. */
    GlobalOptions housekeeping(Consumer<HousekeepingOptions> housekeeping);

    /** The housekeeping's settings, for every topic; a topic's own retention wins over these. */
    interface HousekeepingOptions {

        /** How long finished tasks with this outcome are kept, counted from completion. */
        HousekeepingOptions retain(Outcome outcome, Retention retention);

        /** Keeps finished tasks with this outcome for good. */
        HousekeepingOptions retainForever(Outcome outcome);

        /**
         * Defaults every topic to ephemeral: sets {@link Retention#none()} on {@link Outcome#SUCCEEDED},
         * {@link Outcome#FILTERED}, {@link Outcome#REDUNDANT}, and {@link Outcome#EXPIRED}. Individual
         * topics can override any outcome with {@link TopicOptions#retain(Outcome, Retention)}.
         */
        HousekeepingOptions ephemeral();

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
