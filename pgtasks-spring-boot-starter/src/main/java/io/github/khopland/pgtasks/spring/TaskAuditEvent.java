package io.github.khopland.pgtasks.spring;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Structured audit record emitted for every mutating operator action and every denied operator
 * request on {@link TaskEndpoint}.
 */
public final class TaskAuditEvent {

    private final Instant timestamp;
    private final @Nullable String actor;
    private final TaskOperation operation;
    private final @Nullable String topic;
    private final String action;
    private final Map<String, Object> parameters;
    private final boolean allowed;
    private final @Nullable Object outcome;

    TaskAuditEvent(Instant timestamp, @Nullable String actor, TaskOperation operation, @Nullable String topic,
                   String action, Map<String, Object> parameters, boolean allowed, @Nullable Object outcome) {
        this.timestamp = Objects.requireNonNull(timestamp, "timestamp");
        this.actor = actor;
        this.operation = Objects.requireNonNull(operation, "operation");
        this.topic = topic;
        this.action = Objects.requireNonNull(action, "action");
        Objects.requireNonNull(parameters, "parameters");
        this.parameters = Collections.unmodifiableMap(new LinkedHashMap<>(parameters));
        this.allowed = allowed;
        this.outcome = outcome;
    }

    /** Creates an audit event. */
    public static TaskAuditEvent of(Instant timestamp, @Nullable String actor, TaskOperation operation, @Nullable String topic,
                                    String action, Map<String, Object> parameters, boolean allowed, @Nullable Object outcome) {
        return new TaskAuditEvent(timestamp, actor, operation, topic, action, parameters, allowed, outcome);
    }

    /** When the event was recorded. */
    public Instant timestamp() {
        return timestamp;
    }

    /** The authenticated principal's name, or {@code null} when unauthenticated. */
    public @Nullable String actor() {
        return actor;
    }

    /** The {@link TaskOperation} that was attempted. */
    public TaskOperation operation() {
        return operation;
    }

    /** The topic name, when applicable. */
    public @Nullable String topic() {
        return topic;
    }

    /** The action name (such as {@code revive}, {@code pause}, {@code delete}, an extension action, or a read operation name). */
    public String action() {
        return action;
    }

    /** Non-sensitive request parameters (never raw payloads or sensitive header values). */
    public Map<String, Object> parameters() {
        return parameters;
    }

    /** {@code true} if the operation was authorized, {@code false} if denied. */
    public boolean allowed() {
        return allowed;
    }

    /** For allowed operations, a summary of the result (or error map if it failed); {@code "forbidden"} when denied. */
    public @Nullable Object outcome() {
        return outcome;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskAuditEvent that
            && timestamp.equals(that.timestamp)
            && Objects.equals(actor, that.actor)
            && operation == that.operation
            && Objects.equals(topic, that.topic)
            && action.equals(that.action)
            && parameters.equals(that.parameters)
            && allowed == that.allowed
            && Objects.equals(outcome, that.outcome);
    }

    @Override
    public int hashCode() {
        return Objects.hash(timestamp, actor, operation, topic, action, parameters, allowed, outcome);
    }

    @Override
    public String toString() {
        return "TaskAuditEvent[timestamp=" + timestamp + ", actor=" + actor + ", operation=" + operation
            + ", topic=" + topic + ", action=" + action + ", parameters=" + parameters
            + ", allowed=" + allowed + ", outcome=" + outcome + "]";
    }
}
