package io.github.khopland.pgtasks.ratelimit;

import java.util.Optional;

import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.ExtensionData;
import io.github.khopland.pgtasks.spi.ExtensionEntry;

/**
 * Each topic's window counter, shared by every node: an entry of {@link ClusterRateLimit}'s data,
 * by topic name, holding either a {@link SlidingCounter} or a {@link StrictWindowCounter}. The same
 * on every store, so there is no table or module of its own.
 *
 * <p>An update reads the entry, counts and writes it back at the version it read, in a short
 * transaction of its own, counting by the store's clock: the database's on Postgres, so nodes
 * whose own clocks drift still agree on where the window is. A node whose write finds that
 * another came first, which on Postgres waits for that one's commit, counts again from what it
 * left, so nodes take turns spending one allowance. A counter left as it was isn't written.
 */
final class SharedWindows implements ClusterRateLimit.Counters {

    /** Rounds of counting again before giving up on a topic every node keeps counting at once. */
    private static final int ROUNDS = 100;

    private final ExtensionContext context;
    private final ExtensionData data;

    SharedWindows(ExtensionContext context) {
        this.context = context;
        this.data = context.data();
    }

    @Override
    public <R> R update(String topic, ClusterRateLimit.Mode mode, ClusterRateLimit.Update<R> action) {
        return context.transact("Counting the claims of " + topic + " against its cluster rate limit", transaction -> {
            for (int round = 0; round < ROUNDS; round++) {
                Optional<ExtensionEntry> stored = data.get(transaction, topic);
                WindowCounter counter = stored.map(entry -> decode(entry.value(), mode)).orElseGet(() -> empty(mode));
                R result = action.apply(counter, context.clock().millis());
                if (!counter.changed()) {
                    return result;
                }
                if (data.putIf(transaction, topic, stored.map(ExtensionEntry::version).orElse(0L), counter.encode()).isPresent()) {
                    return result;
                }
                // Another node counted first, and committed: count again from what it left.
            }
            throw new IllegalStateException("The cluster rate limit of " + topic + " kept changing under this node's count");
        });
    }

    static WindowCounter empty(ClusterRateLimit.Mode mode) {
        return mode == ClusterRateLimit.Mode.STRICT ? new StrictWindowCounter() : new SlidingCounter();
    }

    static String encode(WindowCounter counter) {
        return counter.encode();
    }

    /**
     * Decodes a stored counter for {@code mode}. Switching a topic between {@link ClusterRateLimit.Mode#SLIDING}
     * and {@link ClusterRateLimit.Mode#STRICT} detects the other format cleanly and starts fresh in
     * the requested mode rather than failing.
     */
    static WindowCounter decode(String value, ClusterRateLimit.Mode mode) {
        if (StrictWindowCounter.isEncoded(value)) {
            StrictWindowCounter strict = StrictWindowCounter.decode(value);
            return mode == ClusterRateLimit.Mode.STRICT ? strict : new SlidingCounter();
        }
        SlidingCounter sliding = SlidingCounter.decode(value);
        return mode == ClusterRateLimit.Mode.SLIDING ? sliding : new StrictWindowCounter();
    }
}
