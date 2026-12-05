package io.github.khopland.pgtasks.http;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Describes an operator request being authorized by an {@link OperatorAuthorizer}.
 */
public final class TaskOperationRequest {

    private final TaskOperation operation;
    private final @Nullable String topic;
    private final @Nullable String action;
    private final @Nullable String extensionView;

    private TaskOperationRequest(TaskOperation operation, @Nullable String topic, @Nullable String action, @Nullable String extensionView) {
        this.operation = Objects.requireNonNull(operation, "operation");
        this.topic = topic;
        this.action = action;
        this.extensionView = extensionView;
    }

    /** Creates a request for an operation with no specific topic, action, or extension view. */
    public static TaskOperationRequest of(TaskOperation operation) {
        return new TaskOperationRequest(operation, null, null, null);
    }

    /** Request to read the overview. */
    public static TaskOperationRequest overview() {
        return new TaskOperationRequest(TaskOperation.READ_OVERVIEW, null, null, null);
    }

    /** Request to read a topic's status, settings, dead letters, unfinished tasks, or finished history. */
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

    /**
     * Request to mutate tasks on a topic ({@code revive}, {@code discard}, {@code release}, {@code run-now}, {@code cancel}),
     * or one task of it ({@code revive-with-payload}, {@code replay}).
     */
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

    /** The operation being requested. */
    public TaskOperation operation() {
        return operation;
    }

    /** The topic name, when the operation targets a topic (or a task or extension action on a topic). */
    public @Nullable String topic() {
        return topic;
    }

    /** The operator action name (such as {@code revive}, {@code pause}, {@code delete}, or an extension action), when mutating. */
    public @Nullable String action() {
        return action;
    }

    /** The extension operator view name, when reading or acting on an extension view. */
    public @Nullable String extensionView() {
        return extensionView;
    }

    /** Returns a copy with the given topic. */
    public TaskOperationRequest withTopic(@Nullable String topic) {
        return new TaskOperationRequest(operation, topic, action, extensionView);
    }

    /** Returns a copy with the given action name. */
    public TaskOperationRequest withAction(@Nullable String action) {
        return new TaskOperationRequest(operation, topic, action, extensionView);
    }

    /** Returns a copy with the given extension view name. */
    public TaskOperationRequest withExtensionView(@Nullable String extensionView) {
        return new TaskOperationRequest(operation, topic, action, extensionView);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskOperationRequest that
            && operation == that.operation
            && Objects.equals(topic, that.topic)
            && Objects.equals(action, that.action)
            && Objects.equals(extensionView, that.extensionView);
    }

    @Override
    public int hashCode() {
        return Objects.hash(operation, topic, action, extensionView);
    }

    @Override
    public String toString() {
        return "TaskOperationRequest[operation=" + operation + ", topic=" + topic
            + ", action=" + action + ", extensionView=" + extensionView + "]";
    }
}
