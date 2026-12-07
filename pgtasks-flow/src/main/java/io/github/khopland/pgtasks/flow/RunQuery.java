package io.github.khopland.pgtasks.flow;

import org.jspecify.annotations.Nullable;

/**
 * Which runs to list, newest first.
 *
 * @param workflow   only this workflow's runs, or every workflow's
 * @param status     only runs in this status, or in any
 * @param beforeRunId only runs older than this one, to page on from the last one listed
 */
public record RunQuery(@Nullable String workflow, @Nullable RunStatus status, @Nullable Long beforeRunId) {

    /** Every run. */
    public static RunQuery all() {
        return new RunQuery(null, null, null);
    }

    /** A workflow's runs. */
    public static RunQuery of(WorkflowRef<?, ?> workflow) {
        return new RunQuery(workflow.name(), null, null);
    }

    /** Only the runs in this status. */
    public RunQuery withStatus(@Nullable RunStatus status) {
        return new RunQuery(workflow, status, beforeRunId);
    }

    /** Only the runs older than this one. */
    public RunQuery before(@Nullable Long runId) {
        return new RunQuery(workflow, status, runId);
    }

    boolean matches(RunView run) {
        return (workflow == null || workflow.equals(run.workflow()))
            && (status == null || status == run.status())
            && (beforeRunId == null || run.runId() < beforeRunId);
    }
}
