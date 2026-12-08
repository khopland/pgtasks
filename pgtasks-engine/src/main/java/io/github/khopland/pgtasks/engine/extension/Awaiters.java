package io.github.khopland.pgtasks.engine.extension;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Callers on this node waiting for something to finish on any node, such as a task or a workflow
 * run, by key: each waits on a future that completes once a look finds its key finished. Look at
 * the keys a {@linkplain ExtensionContext#channel channel's} messages name with {@link #look}, and
 * at every awaited key with {@link #lookAll} when the reload is told anything may have changed,
 * as it is after a lost connection and on every heartbeat: a lost message only delays a wait.
 *
 * <pre>{@code
 * Awaiters<String, Order> awaiters = new Awaiters<>(keys -> findShipped(keys));
 * Channel shipped = context.channel("shipped", keys -> {
 *     if (keys.isEmpty()) awaiters.lookAll(); else awaiters.look(keys);
 * });
 * // where an order ships: shipped.send(transaction, orderId);
 * }</pre>
 *
 * @param <K> the key a caller waits on
 * @param <V> what the key finished as
 */
public final class Awaiters<K, V> {

    private static final Logger LOGGER = LoggerFactory.getLogger(Awaiters.class);

    /** Finds which keys have finished. */
    @FunctionalInterface
    public interface Finder<K, V> {

        /**
         * Those of the keys that have finished, with what each finished as; keys not finished yet
         * are left out. One that throws is asked again at the next look.
         */
        Map<K, V> finished(Set<K> keys) throws Exception;
    }

    private final Finder<K, V> finder;
    private final Map<K, List<CompletableFuture<V>>> waiting = new ConcurrentHashMap<>();

    /** Awaiters whose looks ask this finder. */
    public Awaiters(Finder<K, V> finder) {
        this.finder = Objects.requireNonNull(finder, "finder");
    }

    /**
     * A future that completes once the key has finished. Looks once now, in case it has already:
     * register before looking, and nothing that finishes in between is missed. Cancelling the
     * future ends the wait.
     */
    public CompletableFuture<V> await(K key) {
        Objects.requireNonNull(key, "key");
        CompletableFuture<V> future = new CompletableFuture<>();
        waiting.computeIfAbsent(key, ignored -> new CopyOnWriteArrayList<>()).add(future);
        var _ = future.whenComplete((value, failure) -> waiting.computeIfPresent(key, (ignored, futures) -> {
            futures.removeIf(each -> isSame(each, future));
            return futures.isEmpty() ? null : futures;
        }));
        look(Set.of(key));
        return future;
    }

    /** Looks at those of these keys that someone awaits, completing the waits of the finished ones. */
    public void look(Set<? extends K> keys) {
        Set<K> wanted = keys.stream().filter(waiting::containsKey).collect(Collectors.toUnmodifiableSet());
        if (wanted.isEmpty()) {
            return;
        }
        Map<K, V> finished;
        try {
            finished = finder.finished(wanted);
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            LOGGER.debug("Couldn't look at {} for their awaiters; looking again on the next heartbeat", wanted, e);
            return;
        }
        finished.forEach((key, value) -> {
            List<CompletableFuture<V>> futures = waiting.get(key);
            if (futures != null) {
                futures.forEach(future -> future.complete(value));
            }
        });
    }

    /** Looks at every key someone awaits, as when anything may have finished. */
    public void lookAll() {
        if (!waiting.isEmpty()) {
            look(Set.copyOf(waiting.keySet()));
        }
    }

    /** Whether no one waits. */
    public boolean isEmpty() {
        return waiting.isEmpty();
    }

    @SuppressWarnings("ReferenceEquality") // this future, not an equal one: futures have no equality of their own
    private static <V> boolean isSame(CompletableFuture<V> one, CompletableFuture<V> other) {
        return one == other;
    }
}
