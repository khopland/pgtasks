package io.github.khopland.pgtasks.memory;

import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.util.Locale;
import java.util.Map;

import io.github.khopland.pgtasks.Outcome;

import org.jspecify.annotations.Nullable;

/** The in-memory tables. Rows are immutable, so a transaction can undo by putting the old row back. */
final class Rows {

    private Rows() {
    }

    enum State {
        SCHEDULED, RETRYING, READY, ACTIVE, SUSPENDED, DEAD_LETTER;

        String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * @param retention per outcome, or null if no node set it
     * @param pausedAt  when it was paused, or null while it isn't
     */
    record Topic(int id, String name, Instant createdAt, @Nullable Map<Outcome, Period> retention, @Nullable Instant pausedAt) {

        Topic withRetention(Map<Outcome, Period> retention) {
            return new Topic(id, name, createdAt, Map.copyOf(retention), pausedAt);
        }

        Topic withPausedAt(@Nullable Instant pausedAt) {
            return new Topic(id, name, createdAt, retention, pausedAt);
        }
    }

    record Node(int id, String name, @Nullable String version, Instant startedAt, Instant heartbeatAt, @Nullable Duration expiry) {

        Node beat(Instant now) {
            return new Node(id, name, version, startedAt, now, expiry);
        }
    }

    record Task(
        int topicId,
        long id,
        String identifier,
        @Nullable String reference,
        @Nullable String payload,
        @Nullable String payloadType,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Instant createdAt,
        @Nullable String outcome,
        @Nullable String previousOutcome,
        @Nullable String output,
        @Nullable String error,
        int attempts,
        @Nullable Instant completedAt,
        Map<String, String> headers
    ) {

        Task finish(String outcome, @Nullable String output, int attempts, Instant now) {
            return new Task(topicId, id, identifier, reference, payload, payloadType, parentId, rootId, createdAt,
                outcome, previousOutcome, output, error, attempts, now, headers);
        }

        Task redundant(Instant now) {
            return new Task(topicId, id, identifier, reference, payload, payloadType, parentId, rootId, createdAt,
                "redundant", previousOutcome, output, error, attempts, now, headers);
        }

        Task replaced() {
            return new Task(topicId, id, identifier, reference, payload, payloadType, parentId, rootId, createdAt,
                "redundant", outcome, output, error, attempts, completedAt, headers);
        }

        Task failed(String error, int attempts) {
            return new Task(topicId, id, identifier, reference, payload, payloadType, parentId, rootId, createdAt,
                outcome, previousOutcome, output, error, attempts, completedAt, headers);
        }

        Task coalesced(@Nullable String payload, @Nullable String payloadType, @Nullable String reference, Map<String, String> headers) {
            return new Task(topicId, id, identifier, reference, payload, payloadType, parentId, rootId, createdAt,
                outcome, previousOutcome, output, error, attempts, completedAt, Map.copyOf(headers));
        }
    }

    record Queued(
        long taskId,
        int topicId,
        String identifier,
        State state,
        int priority,
        @Nullable Instant runAt,
        int attempt,
        @Nullable Integer nodeId,
        @Nullable Instant claimedAt,
        @Nullable String dedupKey,
        int failures,
        @Nullable Instant firstFailedAt,
        int expiries
    ) {

        Queued with(State state, @Nullable Instant runAt, int attempt, @Nullable Integer nodeId, @Nullable Instant claimedAt) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, nodeId, claimedAt, dedupKey, failures, firstFailedAt, expiries);
        }

        /** One more failed run, counted or not. */
        Queued failedAt(Instant now) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, nodeId, claimedAt, dedupKey, failures + 1,
                firstFailedAt == null ? now : firstFailedAt, expiries);
        }

        /** Its node died under it: a failure, and one more expiry. */
        Queued expiredAt(Instant now) {
            Queued failed = failedAt(now);
            return new Queued(taskId, topicId, identifier, failed.state, priority, failed.runAt, attempt, failed.nodeId, failed.claimedAt, dedupKey,
                failed.failures, failed.firstFailedAt, expiries + 1);
        }

        /** A run ended without failing: no failures in a row any more. Expiries stay, since they guard against tasks that take nodes down. */
        Queued withoutFailureStreak() {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, nodeId, claimedAt, dedupKey, 0, null, expiries);
        }

        Queued withoutFailures() {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, nodeId, claimedAt, dedupKey, 0, null, 0);
        }
    }
}
