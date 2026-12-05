package io.github.khopland.pgtasks.http;

/**
 * Receives a {@link TaskAuditEvent} for every mutating operator action (allowed or denied) and
 * every denied read request on {@link OperatorApi} (standalone HTTP server, Spring Boot Actuator
 * endpoint, and the dashboard API).
 *
 * <p>Exceptions thrown by a listener are caught and logged so they never fail an already committed
 * operator action.
 *
 * @see TaskAuditEvent
 */
@FunctionalInterface
public interface TaskAuditListener {

    /** Handles a recorded audit event. */
    void onEvent(TaskAuditEvent event);
}
