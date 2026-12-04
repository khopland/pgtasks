package io.github.khopland.pgtasks.spring;

/**
 * Receives a {@link TaskAuditEvent} for every mutating operator action (allowed or denied) and
 * every denied read request on {@link TaskEndpoint} (both at {@code /actuator/tasks} and at the
 * dashboard's own API).
 *
 * <p>Register one or more beans of this type to forward audit records to your organization's audit
 * log or SIEM. Exceptions thrown by a listener are caught and logged so they never fail an already
 * committed operator action.
 *
 * @see TaskAuditEvent
 */
@FunctionalInterface
public interface TaskAuditListener {

    /** Handles a recorded audit event. */
    void onEvent(TaskAuditEvent event);
}
