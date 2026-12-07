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
    Instant createdAt,
    Instant updatedAt,
    @Nullable Instant finishedAt) {
}
