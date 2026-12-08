package io.github.khopland.pgtasks;

import java.io.Serial;
import java.util.Objects;

import io.github.khopland.pgtasks.admin.TaskView;

/**
 * The task awaited didn't succeed: it was dead-lettered, cancelled, discarded or expired; see
 * {@link Tasks#pushAndAwait}.
 */
public final class TaskFailedException extends Exception {

    @Serial
    private static final long serialVersionUID = 1L;

    private final transient TaskView task;

    /** The task as it ended. */
    public TaskFailedException(TaskView task) {
        super(message(Objects.requireNonNull(task, "task")));
        this.task = task;
    }

    private static String message(TaskView task) {
        String error = task.error();
        return "Task " + task.id() + " (" + task.topic() + "/" + task.identifier() + ") is " + task.state()
            + (error == null ? "" : ": " + firstLine(error));
    }

    private static String firstLine(String error) {
        int end = error.indexOf('\n');
        return end < 0 ? error : error.substring(0, end);
    }

    /** The task as it ended: its state, outcome and error. */
    public TaskView task() {
        return task;
    }
}
