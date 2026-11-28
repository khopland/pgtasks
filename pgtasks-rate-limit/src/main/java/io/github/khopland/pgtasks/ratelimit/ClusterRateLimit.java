package io.github.khopland.pgtasks.ratelimit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.extension.ClaimGate;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.ExtensionContext;
import io.github.khopland.pgtasks.engine.extension.SettingKey;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * A sliding-window rate limit shared by every node on the store. A topic with a positive
 * {@link #PER_WINDOW} may claim that many tasks per {@link #WINDOW} across the cluster. An idle
 * topic can spend a whole window's allowance at once; a busy one gets claims back one at a time as
 * the previous window counts for less, instead of a fresh allowance at each window boundary.
 * Register one with {@code TaskEngine.builder().extension(new ClusterRateLimit())}.
 *
 * <p>The counters are entries of the extension's {@linkplain ExtensionContext#data data}, one per
 * topic, the same on every store: no table, migration or module of its own. Each claim counts in
 * a short transaction of its own, and nodes take turns on a topic's counter. A counter that fails,
 * such as when the database can't be reached, holds the topic back instead of letting it claim
 * without a limit.
 */
public final class ClusterRateLimit implements Extension {

    /** How long the window is; one minute by default, and at least a millisecond. Overrides take {@code 1m} or ISO-8601. */
    public static final SettingKey<Duration> WINDOW =
        SettingKey.duration("cluster.window", Duration.ofMinutes(1)).checking(ClusterRateLimit::window);

    /** Claims allowed per window across all nodes; zero, the default, leaves the topic unlimited. */
    public static final SettingKey<Long> PER_WINDOW =
        SettingKey.of("cluster.per-window", Long.class, 0L, Long::valueOf).checking(ClusterRateLimit::nonNegative);

    /** How long a topic waits after the shared counter failed, before asking it again. */
    static final Duration FAILED_COUNTER_WAIT = Duration.ofSeconds(1);

    private static final Logger LOGGER = LoggerFactory.getLogger(ClusterRateLimit.class);

    /** Each topic's counter, shared by every node; see {@link SharedWindows}. */
    interface Counters {
        /** Applies {@code action} to the topic's counter at the shared time {@code now} (epoch milliseconds), and keeps what it changed. */
        <R> R update(String topic, Update<R> action);
    }

    /** A change to one topic's counter. */
    @FunctionalInterface
    interface Update<R> {
        R apply(SlidingCounter counter, long now);
    }

    private final Function<ExtensionContext, Counters> counters;

    /** Counts in the extension's data in the engine's store. */
    public ClusterRateLimit() {
        this(SharedWindows::new);
    }

    /** With other counters, for tests. */
    ClusterRateLimit(Function<ExtensionContext, Counters> counters) {
        this.counters = Objects.requireNonNull(counters, "counters");
    }

    @Override
    public List<SettingKey<?>> settings() {
        return List.of(WINDOW, PER_WINDOW);
    }

    @Override
    public void install(ExtensionContext context) {
        Counters counter = counters.apply(context);
        // One map per installed gate: one extension instance may serve several engines. A topic
        // polls on one thread per engine, so it holds at most one reservation at a time.
        Map<TopicRef<?>, SlidingCounter.Admission> reservations = new ConcurrentHashMap<>();
        context.claimGate(new ClaimGate() {
            @Override
            public Permit permit(TopicRef<?> topic, int wanted) {
                long limit = context.topicSetting(topic, PER_WINDOW).orElse(0L);
                if (limit <= 0) {
                    return Permit.ANY;
                }
                long window = context.topicSetting(topic, WINDOW).orElse(WINDOW.defaultValue()).toMillis();
                // A reservation left from a permit the engine never settled is handed back first.
                SlidingCounter.Admission stale = reservations.remove(topic);
                SlidingCounter.Admission admitted;
                try {
                    admitted = counter.update(topic.name(), (state, now) -> {
                        if (stale != null) {
                            state.settle(stale, 0, now);
                        }
                        return state.admit(now, window, limit, Math.max(1, wanted));
                    });
                } catch (RuntimeException e) {
                    // The engine claims without a gate that throws; a limit that can't be counted
                    // holds the topic back instead. A stale reservation fades with its window.
                    LOGGER.warn("The shared rate limit counter failed for {}; holding claims back", topic, e);
                    return Permit.waitFor(FAILED_COUNTER_WAIT, "rate limit counter failed");
                }
                if (admitted.waits()) {
                    return Permit.waitFor(admitted.delay());
                }
                reservations.put(topic, admitted);
                return Permit.atMost((int) admitted.reserved());
            }

            @Override
            public void claimed(TopicRef<?> topic, List<Long> taskIds) {
                SlidingCounter.Admission admitted = reservations.remove(topic);
                int tasks = taskIds.size();
                if (admitted != null && tasks < admitted.reserved()) {
                    // Only a claim that got fewer than it reserved has anything to give back.
                    counter.update(topic.name(), (state, now) -> {
                        state.settle(admitted, tasks, now);
                        return true;
                    });
                }
            }
        });
    }

    private static void window(Duration window) {
        if (window.toMillis() < 1) {
            throw new IllegalArgumentException("a rate limit window must be at least a millisecond, not " + window);
        }
    }

    private static void nonNegative(long value) {
        if (value < 0) {
            throw new IllegalArgumentException("a rate limit must not be negative, not " + value);
        }
    }
}
