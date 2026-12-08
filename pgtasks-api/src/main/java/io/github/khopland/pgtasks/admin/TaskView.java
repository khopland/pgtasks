package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.pgtasks.Outcome;

import org.jspecify.annotations.Nullable;

/** A task, unfinished or not. */
public final class TaskView {

    private final String topic;
    private final long id;
    private final String identifier;
    private final String state;
    private final boolean finished;
    private final int attempt;
    private final @Nullable Instant runAt;
    private final int priority;
    private final @Nullable Integer nodeId;
    private final @Nullable String reference;
    private final @Nullable Long parentId;
    private final @Nullable Long rootId;
    private final @Nullable String payload;
    private final @Nullable String payloadType;
    private final @Nullable String output;
    private final @Nullable String error;
    private final @Nullable Outcome previousOutcome;
    private final Instant createdAt;
    private final @Nullable Instant completedAt;
    private final int failures;
    private final @Nullable Instant firstFailedAt;
    private final Map<String, String> headers;
    private final @Nullable Instant expiresAt;
    private final @Nullable String group;
    private final @Nullable TaskProgress progress;
    private final @Nullable Instant cancelRequestedAt;

    private TaskView(Builder builder) {
        this.topic = Objects.requireNonNull(builder.topic, "topic");
        this.id = builder.id;
        this.identifier = Objects.requireNonNull(builder.identifier, "identifier");
        this.state = Objects.requireNonNull(builder.state, "state");
        this.finished = builder.finished;
        this.attempt = builder.attempt;
        this.runAt = builder.runAt;
        this.priority = builder.priority;
        this.nodeId = builder.nodeId;
        this.reference = builder.reference;
        this.parentId = builder.parentId;
        this.rootId = builder.rootId;
        this.payload = builder.payload;
        this.payloadType = builder.payloadType;
        this.output = builder.output;
        this.error = builder.error;
        this.previousOutcome = builder.previousOutcome;
        this.createdAt = Objects.requireNonNull(builder.createdAt, "createdAt");
        this.completedAt = builder.completedAt;
        this.failures = builder.failures;
        this.firstFailedAt = builder.firstFailedAt;
        this.headers = Map.copyOf(builder.headers);
        this.expiresAt = builder.expiresAt;
        this.group = builder.group;
        this.progress = builder.progress;
        this.cancelRequestedAt = builder.cancelRequestedAt;
    }

    /** Starts building a {@link TaskView} with its required identity, state and creation time. */
    public static Builder builder(String topic, long id, String identifier, String state, Instant createdAt) {
        return new Builder(topic, id, identifier, state, createdAt);
    }

    /** The topic's name. */
    public String topic() {
        return topic;
    }

    /** The task's id. */
    public long id() {
        return id;
    }

    /** The application's key. */
    public String identifier() {
        return identifier;
    }

    /**
     * The queue state if unfinished (scheduled, retrying, ready, active, suspended, dead_letter),
     * otherwise the outcome (succeeded, filtered, failed, redundant, cancelled).
     */
    public String state() {
        return state;
    }

    /** Whether it left the queue. */
    public boolean finished() {
        return finished;
    }

    /** The queue state if unfinished, or null if the task has finished. */
    public @Nullable QueueState queueState() {
        return finished ? null : QueueState.of(state);
    }

    /** The terminal outcome if finished, or null if the task is still in the queue. */
    public @Nullable Outcome outcome() {
        return finished ? Outcome.of(state) : null;
    }

    /** The current attempt if unfinished, otherwise the attempts it took. */
    public int attempt() {
        return attempt;
    }

    /** When a delayed or retrying task becomes ready, or null. */
    public @Nullable Instant runAt() {
        return runAt;
    }

    /** Higher runs first. */
    public int priority() {
        return priority;
    }

    /** The node running it while it is active, or null. */
    public @Nullable Integer nodeId() {
        return nodeId;
    }

    /** The correlation value it was pushed with, or null. */
    public @Nullable String reference() {
        return reference;
    }

    /** The task whose handler pushed it, or null. */
    public @Nullable Long parentId() {
        return parentId;
    }

    /** The first task of its flow, or null if it has no parent. */
    public @Nullable Long rootId() {
        return rootId;
    }

    /** The payload as stored, or null if it has none. */
    public @Nullable String payload() {
        return payload;
    }

    /** The codec's type for the payload, or null. */
    public @Nullable String payloadType() {
        return payloadType;
    }

    /** What a success kept, or a filter's reason, or null. */
    public @Nullable String output() {
        return output;
    }

    /** The last recorded failure as JSON, kept from the first failure on. */
    public @Nullable String error() {
        return error;
    }

    /** For a finished task a {@code REPLACE} push marked redundant, the outcome it had, or null. */
    public @Nullable Outcome previousOutcome() {
        return previousOutcome;
    }

    /** When it was pushed. */
    public Instant createdAt() {
        return createdAt;
    }

    /** When it finished, or null. */
    public @Nullable Instant completedAt() {
        return completedAt;
    }

    /** Failed runs in a row while unfinished, counted or not. */
    public int failures() {
        return failures;
    }

    /** When the first of those failed, or null. */
    public @Nullable Instant firstFailedAt() {
        return firstFailedAt;
    }

    /** The headers the task was pushed with. */
    public Map<String, String> headers() {
        return headers;
    }

    /** When an unfinished task expires if not started in time, or null. */
    public @Nullable Instant expiresAt() {
        return expiresAt;
    }

    /** The group the task was pushed in for fair claiming, or null. */
    public @Nullable String group() {
        return group;
    }

    /**
     * How far the running task's handler says it has got, or null: only a running task whose
     * handler reported progress has one.
     */
    public @Nullable TaskProgress progress() {
        return progress;
    }

    /**
     * When an operator asked the running task to stop, or null if none did: its handler is told,
     * and the task ends as {@link Outcome#CANCELLED} once the handler returns. See
     * {@code TaskAdmin.cancelRunning}.
     */
    public @Nullable Instant cancelRequestedAt() {
        return cancelRequestedAt;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskView that
            && topic.equals(that.topic)
            && id == that.id
            && identifier.equals(that.identifier)
            && state.equals(that.state)
            && finished == that.finished
            && attempt == that.attempt
            && Objects.equals(runAt, that.runAt)
            && priority == that.priority
            && Objects.equals(nodeId, that.nodeId)
            && Objects.equals(reference, that.reference)
            && Objects.equals(parentId, that.parentId)
            && Objects.equals(rootId, that.rootId)
            && Objects.equals(payload, that.payload)
            && Objects.equals(payloadType, that.payloadType)
            && Objects.equals(output, that.output)
            && Objects.equals(error, that.error)
            && Objects.equals(previousOutcome, that.previousOutcome)
            && createdAt.equals(that.createdAt)
            && Objects.equals(completedAt, that.completedAt)
            && failures == that.failures
            && Objects.equals(firstFailedAt, that.firstFailedAt)
            && headers.equals(that.headers)
            && Objects.equals(expiresAt, that.expiresAt)
            && Objects.equals(group, that.group)
            && Objects.equals(progress, that.progress)
            && Objects.equals(cancelRequestedAt, that.cancelRequestedAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, id, identifier, state, finished, attempt, runAt, priority, nodeId, reference, parentId, rootId,
            payload, payloadType, output, error, previousOutcome, createdAt, completedAt, failures, firstFailedAt, headers, expiresAt, group,
            progress, cancelRequestedAt);
    }

    @Override
    public String toString() {
        return "TaskView[topic=" + topic + ", id=" + id + ", identifier=" + identifier + ", state=" + state + ", finished=" + finished
            + ", attempt=" + attempt + ", runAt=" + runAt + ", priority=" + priority + ", nodeId=" + nodeId + ", reference=" + reference
            + ", parentId=" + parentId + ", rootId=" + rootId + ", payload=" + payload + ", payloadType=" + payloadType
            + ", output=" + output + ", error=" + error + ", previousOutcome=" + previousOutcome + ", createdAt=" + createdAt
            + ", completedAt=" + completedAt + ", failures=" + failures + ", firstFailedAt=" + firstFailedAt + ", headers=" + headers
            + ", expiresAt=" + expiresAt + ", group=" + group + ", progress=" + progress + ", cancelRequestedAt=" + cancelRequestedAt + "]";
    }

    /** Builds a {@link TaskView}. */
    public static final class Builder {

        private final String topic;
        private final long id;
        private final String identifier;
        private final String state;
        private final Instant createdAt;
        private boolean finished;
        private int attempt;
        private @Nullable Instant runAt;
        private int priority;
        private @Nullable Integer nodeId;
        private @Nullable String reference;
        private @Nullable Long parentId;
        private @Nullable Long rootId;
        private @Nullable String payload;
        private @Nullable String payloadType;
        private @Nullable String output;
        private @Nullable String error;
        private @Nullable Outcome previousOutcome;
        private @Nullable Instant completedAt;
        private int failures;
        private @Nullable Instant firstFailedAt;
        private Map<String, String> headers = Map.of();
        private @Nullable Instant expiresAt;
        private @Nullable String group;
        private @Nullable TaskProgress progress;
        private @Nullable Instant cancelRequestedAt;

        private Builder(String topic, long id, String identifier, String state, Instant createdAt) {
            this.topic = Objects.requireNonNull(topic, "topic");
            this.id = id;
            this.identifier = Objects.requireNonNull(identifier, "identifier");
            this.state = Objects.requireNonNull(state, "state");
            this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
        }

        /** Sets whether the task has finished and left the queue. */
        public Builder finished(boolean finished) {
            this.finished = finished;
            return this;
        }

        /** Sets the current or final attempt count. */
        public Builder attempt(int attempt) {
            this.attempt = attempt;
            return this;
        }

        /** Sets when a delayed or retrying task becomes ready. */
        public Builder runAt(@Nullable Instant runAt) {
            this.runAt = runAt;
            return this;
        }

        /** Sets the task's priority. */
        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        /** Sets the node running the task while active. */
        public Builder nodeId(@Nullable Integer nodeId) {
            this.nodeId = nodeId;
            return this;
        }

        /** Sets the correlation reference. */
        public Builder reference(@Nullable String reference) {
            this.reference = reference;
            return this;
        }

        /** Sets the parent task id. */
        public Builder parentId(@Nullable Long parentId) {
            this.parentId = parentId;
            return this;
        }

        /** Sets the root task id. */
        public Builder rootId(@Nullable Long rootId) {
            this.rootId = rootId;
            return this;
        }

        /** Sets the stored payload text. */
        public Builder payload(@Nullable String payload) {
            this.payload = payload;
            return this;
        }

        /** Sets the codec's payload type name. */
        public Builder payloadType(@Nullable String payloadType) {
            this.payloadType = payloadType;
            return this;
        }

        /** Sets the task output or filter reason. */
        public Builder output(@Nullable String output) {
            this.output = output;
            return this;
        }

        /** Sets the last recorded failure JSON. */
        public Builder error(@Nullable String error) {
            this.error = error;
            return this;
        }

        /** Sets the previous outcome before a {@code REPLACE} push marked the task redundant. */
        public Builder previousOutcome(@Nullable Outcome previousOutcome) {
            this.previousOutcome = previousOutcome;
            return this;
        }

        /** Sets when the task finished. */
        public Builder completedAt(@Nullable Instant completedAt) {
            this.completedAt = completedAt;
            return this;
        }

        /** Sets the consecutive failure count while unfinished. */
        public Builder failures(int failures) {
            this.failures = failures;
            return this;
        }

        /** Sets when the first of those consecutive failures occurred. */
        public Builder firstFailedAt(@Nullable Instant firstFailedAt) {
            this.firstFailedAt = firstFailedAt;
            return this;
        }

        /** Sets the task's headers. */
        public Builder headers(Map<String, String> headers) {
            this.headers = Objects.requireNonNull(headers, "headers");
            return this;
        }

        /** Sets when an unfinished task expires if not started in time. */
        public Builder expiresAt(@Nullable Instant expiresAt) {
            this.expiresAt = expiresAt;
            return this;
        }

        /** Sets the group the task was pushed in. */
        public Builder group(@Nullable String group) {
            this.group = group;
            return this;
        }

        /** Sets how far the running task's handler says it has got. */
        public Builder progress(@Nullable TaskProgress progress) {
            this.progress = progress;
            return this;
        }

        /** Sets when an operator asked the running task to stop. */
        public Builder cancelRequestedAt(@Nullable Instant cancelRequestedAt) {
            this.cancelRequestedAt = cancelRequestedAt;
            return this;
        }

        /** Builds the immutable {@link TaskView}. */
        public TaskView build() {
            return new TaskView(this);
        }
    }
}
