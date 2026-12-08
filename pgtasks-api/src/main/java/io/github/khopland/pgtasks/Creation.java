package io.github.khopland.pgtasks;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * A task to push. Start from {@link #of(String, Object)} and refine with the {@code with*} methods.
 *
 * @param <T> the payload type
 */
public final class Creation<T> {

    /**
     * The longest identifier, reference or dedup key, in bytes of UTF-8. The store indexes them,
     * and Postgres can't index much more than 2.7 KB in one B-tree entry. To key a task by
     * something longer, use a hash of it.
     */
    public static final int MAX_KEY_BYTES = 2048;

    /** The header {@link #awaited()} sets. */
    public static final String AWAITED = "pgtasks-awaited";

    private final String identifier;
    private final @Nullable T payload;
    private final @Nullable String reference;
    private final @Nullable Duration delay;
    private final boolean suspended;
    private final int priority;
    private final @Nullable String dedupKey;
    private final Map<String, String> headers;
    private final @Nullable Instant runAt;
    private final @Nullable Duration ttl;
    private final @Nullable Instant expiresAt;
    private final @Nullable String group;

    private Creation(
        String identifier,
        @Nullable T payload,
        @Nullable String reference,
        @Nullable Duration delay,
        boolean suspended,
        int priority,
        @Nullable String dedupKey,
        Map<String, String> headers,
        @Nullable Instant runAt,
        @Nullable Duration ttl,
        @Nullable Instant expiresAt,
        @Nullable String group
    ) {
        Objects.requireNonNull(identifier, "identifier");
        if (identifier.isEmpty()) {
            throw new IllegalArgumentException("identifier must not be empty");
        }
        Headers.checkKey("identifier", identifier);
        Headers.checkKey("reference", reference);
        Headers.checkKey("dedupKey", dedupKey);
        Headers.checkKey("group", group);
        if (group != null && group.isEmpty()) {
            throw new IllegalArgumentException("group must not be empty");
        }
        Waits.checkDelay("delay", delay);
        Waits.checkRunAt(runAt);
        Waits.checkTtl(ttl);
        Waits.checkExpiresAt(expiresAt);
        if ((delay != null ? 1 : 0) + (runAt != null ? 1 : 0) + (suspended ? 1 : 0) > 1) {
            throw new IllegalArgumentException("a creation is either delayed, due at a time or suspended");
        }
        if (ttl != null && expiresAt != null) {
            throw new IllegalArgumentException("a creation takes either a ttl or an expiresAt, not both");
        }
        this.identifier = identifier;
        this.payload = payload;
        this.reference = reference;
        this.delay = delay;
        this.suspended = suspended;
        this.priority = priority;
        this.dedupKey = dedupKey;
        this.headers = Headers.copy(headers);
        this.runAt = runAt;
        this.ttl = ttl;
        this.expiresAt = expiresAt;
        this.group = group;
    }

    /** A task with this identifier and payload: appended, ready at once, priority 0, no headers. */
    public static <T> Creation<T> of(String identifier, @Nullable T payload) {
        return new Creation<>(identifier, payload, null, null, false, 0, null, Map.of(), null, null, null, null);
    }

    /** The application key, at most {@value #MAX_KEY_BYTES} bytes in UTF-8. */
    public String identifier() {
        return identifier;
    }

    /** The payload, encoded with the topic's codec, or null if the task has none. */
    public @Nullable T payload() {
        return payload;
    }

    /** An optional correlation value, at most {@value #MAX_KEY_BYTES} bytes in UTF-8. */
    public @Nullable String reference() {
        return reference;
    }

    /** If set, the task waits this long before it becomes ready; at most a thousand years. */
    public @Nullable Duration delay() {
        return delay;
    }

    /** If set, the task waits until something releases it. */
    public boolean suspended() {
        return suspended;
    }

    /** Higher runs first; 0 by default, which keeps plain FIFO order. */
    public int priority() {
        return priority;
    }

    /**
     * If set, at most one unfinished task per key and topic exists; a push with a key that is
     * already queued is reported as a duplicate and not stored. At most {@value #MAX_KEY_BYTES}
     * bytes in UTF-8.
     */
    public @Nullable String dedupKey() {
        return dedupKey;
    }

    /**
     * Names and values stored with the task, such as a correlation id. The engine's observers add
     * their own when the task is pushed, such as the current trace's propagation headers; these
     * win over theirs.
     */
    public Map<String, String> headers() {
        return headers;
    }

    /**
     * If set, the task waits until this time before it becomes ready, by the store's clock (the
     * database's, on Postgres). A time that has come when the push is written, the past included,
     * makes it ready at once. Within the years 1 to 9999.
     */
    public @Nullable Instant runAt() {
        return runAt;
    }

    /**
     * If set, the task expires this long after the push if it has not started running by then;
     * positive, at most a thousand years. Mutually exclusive with {@link #expiresAt()}.
     */
    public @Nullable Duration ttl() {
        return ttl;
    }

    /**
     * If set, the task expires at this time, by the store's clock, if it has not started running
     * by then. Within the years 1 to 9999. Mutually exclusive with {@link #ttl()}.
     */
    public @Nullable Instant expiresAt() {
        return expiresAt;
    }

    /**
     * The group the task belongs to for fair claiming, such as a tenant, or null. A topic claims
     * round-robin across the groups that have ready tasks, so one group's backlog doesn't hold
     * back the others, and can cap how many tasks of one group run at once
     * ({@code TopicOptions.maxActivePerGroup}). Tasks without a group share one group of their
     * own. Not empty, at most {@value #MAX_KEY_BYTES} bytes in UTF-8.
     */
    public @Nullable String group() {
        return group;
    }

    /** A correlation value to look the task up by; see {@link #reference()}. */
    public Creation<T> withReference(String reference) {
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt, ttl, expiresAt, group);
    }

    /** Waits this long from the push before the task becomes ready. Replaces a run time or a suspension. */
    public Creation<T> withDelay(Duration delay) {
        return new Creation<>(identifier, payload, reference, delay, false, priority, dedupKey, headers, null, ttl, expiresAt, group);
    }

    /**
     * Waits until this time, by the store's clock, before the task becomes ready: the absolute
     * form of {@link #withDelay}, for work due at a moment rather than after a while. A time that
     * has come when the push is written, the past included, makes it ready at once. Replaces
     * a delay or a suspension.
     */
    public Creation<T> withRunAt(Instant runAt) {
        return new Creation<>(identifier, payload, reference, null, false, priority, dedupKey, headers, Objects.requireNonNull(runAt, "runAt"), ttl, expiresAt, group);
    }

    /** Waits until something releases the task. Replaces a delay or a run time. */
    public Creation<T> asSuspended() {
        return new Creation<>(identifier, payload, reference, null, true, priority, dedupKey, headers, null, ttl, expiresAt, group);
    }

    /**
     * Expires this task if it has not started running within {@code ttl} of the push; finished as
     * {@link Outcome#EXPIRED} without invoking the handler. Replaces any {@link #withExpiresAt}.
     */
    public Creation<T> withTtl(Duration ttl) {
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt,
            Objects.requireNonNull(ttl, "ttl"), null, group);
    }

    /**
     * Expires this task if it has not started running by {@code expiresAt} (by the store's clock);
     * finished as {@link Outcome#EXPIRED} without invoking the handler. Replaces any {@link #withTtl}.
     */
    public Creation<T> withExpiresAt(Instant expiresAt) {
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt,
            null, Objects.requireNonNull(expiresAt, "expiresAt"), group);
    }

    /** Puts the task in a group for fair claiming, such as a tenant; see {@link #group()}. */
    public Creation<T> withGroup(String group) {
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt, ttl, expiresAt,
            Objects.requireNonNull(group, "group"));
    }

    /** Higher runs first among ready tasks; see {@link #priority()}. */
    public Creation<T> withPriority(int priority) {
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt, ttl, expiresAt, group);
    }

    /** At most one unfinished task per key and topic; see {@link #dedupKey()}. */
    public Creation<T> withDedupKey(String dedupKey) {
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt, ttl, expiresAt, group);
    }

    /**
     * Adds a header, or replaces the one with this name. Names starting with {@code pgtasks-} or
     * {@code pgtasks.} are reserved for pgtasks and its extensions, such as {@value #AWAITED}: one
     * set by hand may change how the task is handled, now or in a later release.
     */
    public Creation<T> withHeader(String name, String value) {
        return withHeaders(Map.of(name, value));
    }

    /** Adds these headers, replacing any with the same names; see {@link #withHeader} for the reserved names. */
    public Creation<T> withHeaders(Map<String, String> headers) {
        Map<String, String> merged = new LinkedHashMap<>(this.headers);
        merged.putAll(Headers.copy(headers));
        return new Creation<>(identifier, payload, reference, delay, suspended, priority, dedupKey, merged, runAt, ttl, expiresAt, group);
    }

    /**
     * Has the task say when it finishes, so that {@link Tasks#result} on any node hears it at once,
     * not at that node's next heartbeat. {@link Tasks#pushAndAwait} sets it; set it on a task you
     * push in your own transaction to await it once that commits. It is the header {@value #AWAITED}.
     */
    public Creation<T> awaited() {
        return withHeader(AWAITED, "true");
    }

    /** Whether the task says when it finishes; see {@link #awaited()}. */
    public boolean isAwaited() {
        return headers.containsKey(AWAITED);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Creation<?> that
            && identifier.equals(that.identifier)
            && Objects.equals(payload, that.payload)
            && Objects.equals(reference, that.reference)
            && Objects.equals(delay, that.delay)
            && suspended == that.suspended
            && priority == that.priority
            && Objects.equals(dedupKey, that.dedupKey)
            && headers.equals(that.headers)
            && Objects.equals(runAt, that.runAt)
            && Objects.equals(ttl, that.ttl)
            && Objects.equals(expiresAt, that.expiresAt)
            && Objects.equals(group, that.group);
    }

    @Override
    public int hashCode() {
        return Objects.hash(identifier, payload, reference, delay, suspended, priority, dedupKey, headers, runAt, ttl, expiresAt, group);
    }

    @Override
    public String toString() {
        return "Creation[identifier=" + identifier + ", payload=" + payload + ", reference=" + reference + ", delay=" + delay
            + ", suspended=" + suspended + ", priority=" + priority + ", dedupKey=" + dedupKey + ", headers=" + headers
            + ", runAt=" + runAt + ", ttl=" + ttl + ", expiresAt=" + expiresAt + ", group=" + group + "]";
    }
}
