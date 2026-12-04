package io.github.khopland.pgtasks.spring;

/**
 * Operations exposed by the {@code tasks} Actuator endpoint and the dashboard API.
 *
 * @see TaskOperationAuthorizer
 */
public enum TaskOperation {

    /** Reading the overview ({@code GET /actuator/tasks}). */
    READ_OVERVIEW,

    /** Reading a topic's status, settings, dead letters or unfinished tasks. */
    READ_TOPIC,

    /** Reading a single task by id. */
    READ_TASK,

    /** Reading sensitive task values: payloads, outputs, header values and error messages or stack traces. */
    READ_VALUES,

    /** Mutating tasks on a topic ({@code revive}, {@code discard}, {@code release}, {@code run-now}, {@code cancel}). */
    MUTATE_TASKS,

    /** Mutating topic state or history ({@code pause}, {@code resume}, {@code purge}, {@code delete}). */
    MUTATE_TOPIC,

    /** Reading an extension's operator view ({@code GET /actuator/tasks/extensions/{view}}). */
    READ_EXTENSION,

    /** Running an extension's operator action ({@code POST /actuator/tasks/extensions/{view}/{action}}). */
    MUTATE_EXTENSION;

    /** Whether this operation mutates tasks, topic state or extension state. */
    public boolean isMutating() {
        return this == MUTATE_TASKS || this == MUTATE_TOPIC || this == MUTATE_EXTENSION;
    }
}
