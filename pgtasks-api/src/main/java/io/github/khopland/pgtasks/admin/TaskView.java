package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * A task, unfinished or not.
 *
 * @param topic           the topic's name
 * @param id              the task's id
 * @param identifier      the application's key
 * @param state           the queue state if unfinished (scheduled, retrying, ready, active,
 *                        suspended, dead_letter), otherwise the outcome (succeeded, filtered,
 *                        failed, redundant, recreated, cancelled)
 * @param finished        whether it left the queue
 * @param attempt         the current attempt if unfinished, otherwise the attempts it took
 * @param runAt           when a delayed or retrying task becomes ready, or null
 * @param priority        higher runs first
 * @param nodeId          the node running it while it is active, or null
 * @param reference       the correlation value it was pushed with, or null
 * @param parentId        the task whose handler pushed it, or null
 * @param rootId          the first task of its flow, or null if it has no parent
 * @param payload         the payload as stored, or null if it has none
 * @param payloadType     the codec's type for the payload, or null
 * @param output          what a success kept, or a filter's reason, or null
 * @param error           the last recorded failure as JSON, kept from the first failure on
 * @param previousOutcome for a finished task a {@code REPLACE} push marked redundant, the outcome
 *                        it had, or null
 * @param createdAt       when it was pushed
 * @param completedAt     when it finished, or null
 * @param failures        failed runs in a row while unfinished, counted or not
 * @param firstFailedAt   when the first of those failed, or null
 * @param headers         the headers the task was pushed with
 */
public record TaskView(
    String topic,
    long id,
    String identifier,
    String state,
    boolean finished,
    int attempt,
    @Nullable Instant runAt,
    int priority,
    @Nullable Integer nodeId,
    @Nullable String reference,
    @Nullable Long parentId,
    @Nullable Long rootId,
    @Nullable String payload,
    @Nullable String payloadType,
    @Nullable String output,
    @Nullable String error,
    @Nullable String previousOutcome,
    Instant createdAt,
    @Nullable Instant completedAt,
    int failures,
    @Nullable Instant firstFailedAt,
    Map<String, String> headers
) {

    public TaskView {
        headers = Map.copyOf(headers);
    }
}
