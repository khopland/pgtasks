package io.github.khopland.pgtasks.memory;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;

import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.Retention;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskProgress;

import org.jspecify.annotations.Nullable;

/** The in-memory tables. Rows are immutable, so a transaction can undo by putting the old row back. */
final class Rows {

    private Rows() {
    }

    /**
     * @param retention           per outcome (finite or zero only), or null if no node set it
     * @param lastOutputRetention how long idle identifier_state entries are kept, or null for forever
     * @param pausedAt            when it was paused, or null while it isn't
     */
    record Topic(
        int id,
        String name,
        @Nullable Map<Outcome, Retention> retention,
        @Nullable Duration lastOutputRetention,
        @Nullable Instant pausedAt
    ) {

        Topic withRetention(Map<Outcome, Retention> retention) {
            Map<Outcome, Retention> stored = new EnumMap<>(Outcome.class);
            retention.forEach((outcome, policy) -> {
                if (!policy.isForever()) {
                    stored.put(outcome, policy);
                }
            });
            return new Topic(id, name, Map.copyOf(stored), lastOutputRetention, pausedAt);
        }

        Topic withLastOutputRetention(@Nullable Duration lastOutputRetention) {
            return new Topic(id, name, retention, lastOutputRetention, pausedAt);
        }

        Topic withPausedAt(@Nullable Instant pausedAt) {
            return new Topic(id, name, retention, lastOutputRetention, pausedAt);
        }
    }

    record Node(int id, String name, @Nullable String version, Instant startedAt, Instant heartbeatAt, @Nullable Duration expiry) {

        Node beat(Instant now) {
            return new Node(id, name, version, startedAt, now, expiry);
        }
    }

    /** A finished task row in history. */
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
        String outcome,
        @Nullable String previousOutcome,
        @Nullable String output,
        @Nullable String error,
        int attempts,
        Instant completedAt,
        Map<String, String> headers,
        @Nullable String group
    ) {

        static Task fromQueued(Queued q, String outcome, @Nullable String output, int attempts, Instant completedAt) {
            return new Task(q.topicId(), q.taskId(), q.identifier(), q.reference(), q.payload(), q.payloadType(),
                q.parentId(), q.rootId(), q.createdAt(), outcome, null, output, q.error(), attempts, completedAt, q.headers(), q.group());
        }

        Task replaced() {
            return new Task(topicId, id, identifier, reference, payload, payloadType, parentId, rootId, createdAt,
                "redundant", outcome, output, error, attempts, completedAt, headers, group);
        }
    }

    /** Self-contained unfinished task row in the queue. */
    record Queued(
        long taskId,
        int topicId,
        String identifier,
        QueueState state,
        int priority,
        @Nullable Instant runAt,
        int attempt,
        int claims,
        @Nullable Integer nodeId,
        @Nullable Instant claimedAt,
        @Nullable String dedupKey,
        int failures,
        @Nullable Instant firstFailedAt,
        int expiries,
        @Nullable String reference,
        @Nullable String payload,
        @Nullable String payloadType,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Map<String, String> headers,
        @Nullable String error,
        Instant createdAt,
        @Nullable Instant expiresAt,
        @Nullable String group,
        @Nullable TaskProgress progress,
        @Nullable Instant cancelRequestedAt
    ) {

        Queued with(QueueState state, @Nullable Instant runAt, int attempt, @Nullable Integer nodeId, @Nullable Instant claimedAt) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures, firstFailedAt, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }

        Queued withError(@Nullable String error) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures, firstFailedAt, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }

        /**
         * Claimed by the node: the next attempt and the next claim number. Started, the deadline
         * no longer applies, through retries and dead letters alike.
         */
        Queued claimedBy(int nodeId, Instant now) {
            return new Queued(taskId, topicId, identifier, QueueState.ACTIVE, priority, null, attempt + 1, claims + 1, nodeId, now, dedupKey,
                failures, firstFailedAt, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, null, group, null, cancelRequestedAt);
        }

        /** What the running task's handler last reported. */
        Queued withProgress(TaskProgress progress) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures, firstFailedAt, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group,
                progress, cancelRequestedAt);
        }

        /** Asked to stop while it runs, or no longer. */
        Queued withCancelRequestedAt(@Nullable Instant cancelRequestedAt) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures, firstFailedAt, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group,
                progress, cancelRequestedAt);
        }

        /** One more failed run, counted or not. */
        Queued failedAt(Instant now, @Nullable String error) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures + 1, firstFailedAt == null ? now : firstFailedAt, expiries,
                reference, payload, payloadType, parentId, rootId, headers, error != null ? error : this.error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }

        /** Its node died under it: a failure, and one more expiry. */
        Queued expiredAt(Instant now, String error) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures + 1, firstFailedAt == null ? now : firstFailedAt, expiries + 1,
                reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }

        /** A run ended without failing: no failures in a row any more. Expiries stay. */
        Queued withoutFailureStreak() {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                0, null, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }

        /** Revived: no failures, expiries or request to stop left. */
        Queued withoutFailures() {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                0, null, 0, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group, progress, null);
        }

        Queued withPayload(@Nullable String payload, @Nullable String payloadType) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, nodeId, claimedAt, dedupKey,
                failures, firstFailedAt, expiries, reference, payload, payloadType, parentId, rootId, headers, error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }

        Queued coalesced(QueueState state, @Nullable Instant runAt, int priority, @Nullable String payload,
                         @Nullable String payloadType, @Nullable String reference, Map<String, String> headers,
                         @Nullable Instant expiresAt, @Nullable String group) {
            return new Queued(taskId, topicId, identifier, state, priority, runAt, attempt, claims, null, null, dedupKey,
                0, null, expiries, reference, payload, payloadType, parentId, rootId, Map.copyOf(headers), error, createdAt, expiresAt, group, progress, cancelRequestedAt);
        }
    }
}
