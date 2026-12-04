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
 *
 * @param timestamp  when the event was recorded
 * @param actor      the authenticated principal's name, or {@code null} when unauthenticated
 * @param operation  the {@link TaskOperation} that was attempted
 * @param topic      the topic name, when applicable
 * @param action     the action name (such as {@code revive}, {@code pause}, {@code delete}, an extension action, or a read operation name)
 * @param parameters non-sensitive request parameters (never raw payloads or sensitive header values)
 * @param allowed    {@code true} if the operation was authorized, {@code false} if denied
 * @param outcome    for allowed operations, a summary of the result (or error map if it failed); {@code "forbidden"} when denied
 */
public record TaskAuditEvent(
    Instant timestamp,
    @Nullable String actor,
    TaskOperation operation,
    @Nullable String topic,
    String action,
    Map<String, Object> parameters,
    boolean allowed,
    @Nullable Object outcome
) {

    public TaskAuditEvent {
        Objects.requireNonNull(timestamp, "timestamp");
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(parameters, "parameters");
        parameters = Collections.unmodifiableMap(new LinkedHashMap<>(parameters));
    }
}
