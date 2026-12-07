package io.github.khopland.pgtasks.flow;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * A run as stored, for operators and tests.
 *
 * @param runId      the run's id
 * @param workflow   the workflow's name
 * @param runKey     the key it was started with
 * @param version    the workflow's version when it started
 * @param status     where it is
 * @param activation how many activations it had: the fence its checkpoints match on
 * @param input      its input, encoded
 * @param output     its output, encoded, once it completed
 * @param error      why it failed or got stuck
 * @param journalLength how many events its journal has
 * @param waitingFor what it waits for, while {@link RunStatus#WAITING}: a timer, a signal's name, a step's next attempt
 * @param wakeAt     when it wakes up next, while waiting, if at a time: a timer, a timeout or its deadline
 * @param cancelRequested why it was asked to stop, if it was
 * @param deadline   when it is cancelled if still unfinished, if it has a deadline
 * @param parentRunId the run that started it as a child, if one did
 * @param generation how many times it continued as new ({@link Flow#continueAsNew})
 * @param createdAt  when it was started
 * @param updatedAt  when it last changed
 * @param finishedAt when it finished, if it has
 */
public record RunView(
    long runId,
    String workflow,
    String runKey,
    int version,
    RunStatus status,
    long activation,
    @Nullable String input,
    @Nullable String output,
    @Nullable String error,
    int journalLength,
    @Nullable String waitingFor,
    @Nullable Instant wakeAt,
    @Nullable String cancelRequested,
    @Nullable Instant deadline,
    @Nullable Long parentRunId,
    int generation,
    Instant createdAt,
    Instant updatedAt,
    @Nullable Instant finishedAt) {
}
