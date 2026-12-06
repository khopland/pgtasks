package io.github.khopland.pgtasks;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import org.jspecify.annotations.Nullable;

/**
 * A claimed task, as a handler sees it.
 *
 * @param <T> the payload type
 */
public final class Task<T> {

    private final TopicRef<T> topic;
    private final long id;
    private final String identifier;
    private final @Nullable T payload;
    private final int attempt;
    private final @Nullable String reference;
    private final @Nullable Long parentId;
    private final @Nullable Long rootId;
    private final Instant createdAt;
    private final Instant claimedAt;
    private final Map<String, String> headers;
    private final @Nullable String previousOutput;
    private final @Nullable Instant expiresAt;
    private final @Nullable String group;

    private Task(Builder<T> builder) {
        this.topic = Objects.requireNonNull(builder.topic, "topic");
        this.id = builder.id;
        this.identifier = Objects.requireNonNull(builder.identifier, "identifier");
        this.payload = builder.payload;
        this.attempt = builder.attempt;
        this.reference = builder.reference;
        this.parentId = builder.parentId;
        this.rootId = builder.rootId;
        this.createdAt = Objects.requireNonNull(builder.createdAt, "createdAt");
        this.claimedAt = Objects.requireNonNull(builder.claimedAt, "claimedAt");
        this.headers = Headers.copy(builder.headers);
        this.previousOutput = builder.previousOutput;
        this.expiresAt = builder.expiresAt;
        this.group = builder.group;
    }

    /** Starts building a claimed task with its required identity and timestamps. */
    public static <T> Builder<T> builder(TopicRef<T> topic, long id, String identifier, int attempt, Instant createdAt, Instant claimedAt) {
        return new Builder<>(topic, id, identifier, attempt, createdAt, claimedAt);
    }

    /** A minimal first-attempt task with epoch timestamps and no optional metadata, convenient for tests. */
    public static <T> Task<T> of(TopicRef<T> topic, long id, String identifier, @Nullable T payload) {
        return builder(topic, id, identifier, 1, Instant.EPOCH, Instant.EPOCH).payload(payload).build();
    }

    /** The topic the task belongs to. */
    public TopicRef<T> topic() {
        return topic;
    }

    /** The task's sequence number, unique across topics. */
    public long id() {
        return id;
    }

    /** The application key used for insertion policies and ordering. */
    public String identifier() {
        return identifier;
    }

    /** The decoded payload, or {@code null} if the task has none. */
    public @Nullable T payload() {
        return payload;
    }

    /**
     * The counted attempt this claim belongs to, starting at 1. Suspended, delayed runs, and
     * failures the retry policy doesn't count, don't count.
     */
    public int attempt() {
        return attempt;
    }

    /** An optional correlation value. */
    public @Nullable String reference() {
        return reference;
    }

    /** The task that pushed this one, if any. */
    public @Nullable Long parentId() {
        return parentId;
    }

    /** The first task of the flow this one belongs to, if it has a parent. */
    public @Nullable Long rootId() {
        return rootId;
    }

    /** When the task was pushed. */
    public Instant createdAt() {
        return createdAt;
    }

    /** When this attempt was claimed. */
    public Instant claimedAt() {
        return claimedAt;
    }

    /**
     * Names and values stored with the task when it was pushed: the creation's own, and what the
     * engine's observers added, such as the pushing code's trace propagation headers
     * ({@code traceparent}, {@code tracestate}, {@code baggage}, {@code b3}) or MDC values.
     */
    public Map<String, String> headers() {
        return headers;
    }

    /**
     * The latest non-null output from a previous succeeded task for the same identifier, when the
     * topic has {@code keepLastOutput} enabled; {@code null} otherwise.
     */
    public @Nullable String previousOutput() {
        return previousOutput;
    }

    /** When this task was set to expire if not started in time, or {@code null} if it has no deadline. */
    public @Nullable Instant expiresAt() {
        return expiresAt;
    }

    /** The group the task was pushed in for fair claiming, such as a tenant, or {@code null}; see {@link Creation#group()}. */
    public @Nullable String group() {
        return group;
    }

    /**
     * A key that stays the same across automatic retries of this task, for deduplicating
     * external effects. Pushing the work again makes a new task, and so a new key.
     */
    public String idempotencyKey() {
        return topic.name() + "/" + id;
    }

    /** The reference, if the task was pushed with one. */
    public Optional<String> findReference() {
        return Optional.ofNullable(reference);
    }

    /** The latest non-null output from a previous succeeded task for the same identifier, if kept. */
    public Optional<String> findPreviousOutput() {
        return Optional.ofNullable(previousOutput);
    }

    /** When this task was set to expire if not started in time, if it has a deadline. */
    public Optional<Instant> findExpiresAt() {
        return Optional.ofNullable(expiresAt);
    }

    /** The group the task was pushed in for fair claiming, if any; see {@link Creation#group()}. */
    public Optional<String> findGroup() {
        return Optional.ofNullable(group);
    }

    /** The value of a header the task was pushed with. */
    public Optional<String> header(String name) {
        return Optional.ofNullable(headers.get(name));
    }

    /** The task whose handler pushed this one, if a handler did. */
    public OptionalLong findParentId() {
        return parentId == null ? OptionalLong.empty() : OptionalLong.of(parentId);
    }

    /** The root of this task's flow: its root, or the task itself if it has no parent. */
    public long flowRootId() {
        return rootId == null ? id : rootId;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Task<?> that
            && topic.equals(that.topic)
            && id == that.id
            && identifier.equals(that.identifier)
            && Objects.equals(payload, that.payload)
            && attempt == that.attempt
            && Objects.equals(reference, that.reference)
            && Objects.equals(parentId, that.parentId)
            && Objects.equals(rootId, that.rootId)
            && createdAt.equals(that.createdAt)
            && claimedAt.equals(that.claimedAt)
            && headers.equals(that.headers)
            && Objects.equals(previousOutput, that.previousOutput)
            && Objects.equals(expiresAt, that.expiresAt)
            && Objects.equals(group, that.group);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, id, identifier, payload, attempt, reference, parentId, rootId, createdAt, claimedAt, headers, previousOutput, expiresAt, group);
    }

    @Override
    public String toString() {
        return "Task[topic=" + topic + ", id=" + id + ", identifier=" + identifier + ", payload=" + payload + ", attempt=" + attempt
            + ", reference=" + reference + ", parentId=" + parentId + ", rootId=" + rootId + ", createdAt=" + createdAt
            + ", claimedAt=" + claimedAt + ", headers=" + headers + ", previousOutput=" + previousOutput + ", expiresAt=" + expiresAt
            + ", group=" + group + "]";
    }

    /** Builds a {@link Task}. */
    public static final class Builder<T> {

        private final TopicRef<T> topic;
        private final long id;
        private final String identifier;
        private final int attempt;
        private final Instant createdAt;
        private final Instant claimedAt;
        private @Nullable T payload;
        private @Nullable String reference;
        private @Nullable Long parentId;
        private @Nullable Long rootId;
        private Map<String, String> headers = Map.of();
        private @Nullable String previousOutput;
        private @Nullable Instant expiresAt;
        private @Nullable String group;

        private Builder(TopicRef<T> topic, long id, String identifier, int attempt, Instant createdAt, Instant claimedAt) {
            this.topic = Objects.requireNonNull(topic, "topic");
            this.id = id;
            this.identifier = Objects.requireNonNull(identifier, "identifier");
            this.attempt = attempt;
            this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
            this.claimedAt = Objects.requireNonNull(claimedAt, "claimedAt");
        }

        /** Sets the decoded payload. */
        public Builder<T> payload(@Nullable T payload) {
            this.payload = payload;
            return this;
        }

        /** Sets the optional correlation reference. */
        public Builder<T> reference(@Nullable String reference) {
            this.reference = reference;
            return this;
        }

        /** Sets the parent task id. */
        public Builder<T> parentId(@Nullable Long parentId) {
            this.parentId = parentId;
            return this;
        }

        /** Sets the root task id. */
        public Builder<T> rootId(@Nullable Long rootId) {
            this.rootId = rootId;
            return this;
        }

        /** Sets the headers stored with the task. */
        public Builder<T> headers(Map<String, String> headers) {
            this.headers = Objects.requireNonNull(headers, "headers");
            return this;
        }

        /** Sets the latest non-null output carried over from a previous succeeded task for this identifier. */
        public Builder<T> previousOutput(@Nullable String previousOutput) {
            this.previousOutput = previousOutput;
            return this;
        }

        /** Sets the task's expiration deadline, if any. */
        public Builder<T> expiresAt(@Nullable Instant expiresAt) {
            this.expiresAt = expiresAt;
            return this;
        }

        /** Sets the task's group, if any. */
        public Builder<T> group(@Nullable String group) {
            this.group = group;
            return this;
        }

        /** Builds the immutable {@link Task}. */
        public Task<T> build() {
            return new Task<>(this);
        }
    }
}
