package io.github.khopland.pgtasks.engine;

import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;


/**
 * Per-topic settings. {@link #defaults()} is safe in production; change only what differs.
 *
 * @param batchSize      most tasks claimed per batch
 * @param concurrency    batches in flight per topic on one node
 * @param ordering       per-identifier ordering
 * @param retry          what happens to failed attempts
 * @param batchDeadline  a batch whose handler runs longer is cancelled: what its deciders decided
 *                       by then stands, the tasks still being decided fail, and those not started
 *                       go back without an attempt
 * @param pollInterval   fallback poll when no notification arrives
 * @param retention      how long finished tasks are kept per outcome, counted from completion;
 *                       an outcome that isn't listed is kept forever ({@link Retention#forever()})
 * @param keepLastOutput      whether to keep each identifier's latest non-null success output and
 *                            pass it to the next claimed task
 * @param lastOutputRetention how long idle carried-over last outputs are kept before housekeeping
 *                            prunes them; {@link Retention#forever()} by default
 * @param maxActivePerGroup   the most tasks of one {@linkplain io.github.khopland.pgtasks.Creation#group() group}
 *                            active at once across the cluster, or 0 for no cap
 */
record TopicSettings(
    int batchSize,
    int concurrency,
    Ordering ordering,
    Retry retry,
    Duration batchDeadline,
    Duration pollInterval,
    Map<Outcome, Retention> retention,
    boolean keepLastOutput,
    Retention lastOutputRetention,
    int maxActivePerGroup
) {

    /**
     * Succeeded and cancelled 30 days, filtered, redundant and expired 7 days, failed forever. A
     * cancellation is an operator's decision, kept as long as a success so it can be looked up.
     */
    public static final Map<Outcome, Retention> DEFAULT_RETENTION = Map.of(
        Outcome.SUCCEEDED, Retention.ofDays(30),
        Outcome.CANCELLED, Retention.ofDays(30),
        Outcome.FILTERED, Retention.ofDays(7),
        Outcome.REDUNDANT, Retention.ofDays(7),
        Outcome.EXPIRED, Retention.ofDays(7)
    );

    public TopicSettings {
        Objects.requireNonNull(ordering, "ordering");
        Objects.requireNonNull(retry, "retry");
        Objects.requireNonNull(batchDeadline, "batchDeadline");
        Objects.requireNonNull(pollInterval, "pollInterval");
        checkLastOutputRetention(lastOutputRetention);
        if (maxActivePerGroup < 0) {
            throw new IllegalArgumentException("maxActivePerGroup must be at least 1, or 0 for no cap");
        }
        if (batchSize < 1 || concurrency < 1) {
            throw new IllegalArgumentException("batchSize and concurrency must be at least 1");
        }
        if (!batchDeadline.isPositive() || !pollInterval.isPositive()) {
            throw new IllegalArgumentException("batchDeadline and pollInterval must be positive");
        }
        Map<Outcome, Retention> cleaned = new EnumMap<>(Outcome.class);
        retention.forEach((outcome, policy) -> {
            checkRetention(outcome, policy);
            if (!policy.isForever()) {
                cleaned.put(outcome, policy);
            }
        });
        retention = Map.copyOf(cleaned);
    }

    static Retention checkRetention(Outcome outcome, Retention retention) {
        Objects.requireNonNull(outcome, "outcome");
        return Objects.requireNonNull(retention, () -> "retention of " + outcome.label());
    }

    static Retention checkLastOutputRetention(Retention retention) {
        Objects.requireNonNull(retention, "lastOutputRetention");
        if (retention.isNone()) {
            throw new IllegalArgumentException("lastOutputRetention must be positive or forever; to disable last output carry-over, set keepLastOutput(false)");
        }
        return retention;
    }

    /** Effective retention policy for {@code outcome}; absent outcomes are kept forever. */
    Retention retentionOf(Outcome outcome) {
        return retention.getOrDefault(outcome, Retention.forever());
    }

    /** Whether finished rows for {@code outcome} are written to history (false when {@link Retention#none()}). */
    boolean keepsHistory(Outcome outcome) {
        return !retentionOf(outcome).isNone();
    }

    /** 100 tasks per batch, 2 batches per node, FIFO, standard retry, 30 min deadline, 30 s poll. */
    public static TopicSettings defaults() {
        return new TopicSettings(100, 2, Ordering.FIFO, Retry.standard(), Duration.ofMinutes(30), Duration.ofSeconds(30),
            DEFAULT_RETENTION, false, Retention.forever(), 0);
    }

    public TopicSettings withBatchSize(int batchSize) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withConcurrency(int concurrency) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withOrdering(Ordering ordering) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withRetry(Retry retry) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withBatchDeadline(Duration batchDeadline) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withPollInterval(Duration pollInterval) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withRetention(Map<Outcome, Retention> retention) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withKeepLastOutput(boolean keepLastOutput) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withLastOutputRetention(Retention lastOutputRetention) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    public TopicSettings withMaxActivePerGroup(int maxActivePerGroup) {
        return new TopicSettings(batchSize, concurrency, ordering, retry, batchDeadline, pollInterval, retention, keepLastOutput, lastOutputRetention, maxActivePerGroup);
    }

    /** Whether finishing a task may let a claim take one it couldn't before, which no notification announces. */
    boolean finishingUnblocks() {
        return ordering != Ordering.FIFO || maxActivePerGroup > 0;
    }

}
