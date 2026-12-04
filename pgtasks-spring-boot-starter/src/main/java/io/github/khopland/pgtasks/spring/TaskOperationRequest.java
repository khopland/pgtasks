package io.github.khopland.pgtasks.spring;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Describes an operator request being authorized by a {@link TaskOperationAuthorizer}.
 *
 * @param operation     the operation being requested
 * @param topic         the topic name, when the operation targets a topic (or a task or extension action on a topic)
 * @param action        the operator action name (such as {@code revive}, {@code pause}, {@code delete}, or an extension action), when mutating
 * @param extensionView the extension operator view name, when reading or acting on an extension view
 */
public record TaskOperationRequest(
    TaskOperation operation,
    @Nullable String topic,
    @Nullable String action,
    @Nullable String extensionView
) {

    public TaskOperationRequest {
        Objects.requireNonNull(operation, "operation");
    }

    /** Request to read the overview. */
    public static TaskOperationRequest overview() {
        return new TaskOperationRequest(TaskOperation.READ_OVERVIEW, null, null, null);
    }

    /** Request to read a topic's status, settings, dead letters or unfinished tasks. */
    public static TaskOperationRequest readTopic(String topic) {
        return new TaskOperationRequest(TaskOperation.READ_TOPIC, Objects.requireNonNull(topic, "topic"), null, null);
    }

    /** Request to read a single task, with its topic when known. */
    public static TaskOperationRequest readTask(@Nullable String topic) {
        return new TaskOperationRequest(TaskOperation.READ_TASK, topic, null, null);
    }

    /** Request to see sensitive values (payloads, outputs, header values and error details), with the topic when known. */
    public static TaskOperationRequest readValues(@Nullable String topic) {
        return new TaskOperationRequest(TaskOperation.READ_VALUES, topic, null, null);
    }

    /** Request to mutate tasks on a topic ({@code revive}, {@code discard}, {@code release}, {@code run-now}, {@code cancel}). */
    public static TaskOperationRequest mutateTasks(String topic, String action) {
        return new TaskOperationRequest(TaskOperation.MUTATE_TASKS, Objects.requireNonNull(topic, "topic"),
            Objects.requireNonNull(action, "action"), null);
    }

    /** Request to mutate topic state or history ({@code pause}, {@code resume}, {@code purge}, {@code delete}). */
    public static TaskOperationRequest mutateTopic(String topic, String action) {
        return new TaskOperationRequest(TaskOperation.MUTATE_TOPIC, Objects.requireNonNull(topic, "topic"),
            Objects.requireNonNull(action, "action"), null);
    }

    /** Request to read an extension's operator view. */
    public static TaskOperationRequest readExtension(String extensionView) {
        return new TaskOperationRequest(TaskOperation.READ_EXTENSION, null, null, Objects.requireNonNull(extensionView, "extensionView"));
    }

    /** Request to run an extension's operator action. */
    public static TaskOperationRequest mutateExtension(String extensionView, String action, @Nullable String topic) {
        return new TaskOperationRequest(TaskOperation.MUTATE_EXTENSION, topic, Objects.requireNonNull(action, "action"),
            Objects.requireNonNull(extensionView, "extensionView"));
    }
}
