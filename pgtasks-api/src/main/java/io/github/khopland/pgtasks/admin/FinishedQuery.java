package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.pgtasks.Outcome;

import org.jspecify.annotations.Nullable;

/**
 * Which finished tasks of a topic: some by id or all, after an id (for paging), narrowed by
 * identifier, reference, outcome, one header's value, when they were pushed, when they completed,
 * and their last error. Every condition that is set must hold; null, or no outcomes, means any.
 */
public final class FinishedQuery {

    /** Every finished task of the topic. */
    public static final FinishedQuery ALL = new FinishedQuery(null, 0, null, null, Set.of(), null, null, null, null, null, null, null);

    private final @Nullable List<Long> taskIds;
    private final long afterId;
    private final @Nullable String identifier;
    private final @Nullable String reference;
    private final Set<Outcome> outcomes;
    private final @Nullable String headerName;
    private final @Nullable String headerValue;
    private final @Nullable Instant createdFrom;
    private final @Nullable Instant createdUntil;
    private final @Nullable Instant completedFrom;
    private final @Nullable Instant completedUntil;
    private final @Nullable String error;

    private FinishedQuery(@Nullable Collection<Long> taskIds, long afterId, @Nullable String identifier, @Nullable String reference,
                          Set<Outcome> outcomes, @Nullable String headerName, @Nullable String headerValue,
                          @Nullable Instant createdFrom, @Nullable Instant createdUntil,
                          @Nullable Instant completedFrom, @Nullable Instant completedUntil, @Nullable String error) {
        this.taskIds = taskIds == null ? null : List.copyOf(taskIds);
        this.afterId = afterId;
        this.identifier = identifier;
        this.reference = reference;
        this.outcomes = outcomes.isEmpty() ? Set.of() : Set.copyOf(EnumSet.copyOf(outcomes));
        if ((headerName == null) != (headerValue == null)) {
            throw new IllegalArgumentException("A header condition needs both a name and a value");
        }
        if (headerName != null && headerName.isEmpty()) {
            throw new IllegalArgumentException("A header name must not be empty");
        }
        this.headerName = headerName;
        this.headerValue = headerValue;
        this.createdFrom = createdFrom;
        this.createdUntil = createdUntil;
        this.completedFrom = completedFrom;
        this.completedUntil = completedUntil;
        this.error = error;
    }

    /** These tasks, if they are finished. */
    public static FinishedQuery ids(Collection<Long> taskIds) {
        return ALL.withIds(Objects.requireNonNull(taskIds, "taskIds"));
    }

    /** These tasks only, or null for all. */
    public @Nullable List<Long> taskIds() {
        return taskIds;
    }

    /** Only tasks with a higher id; 0 for the first page. */
    public long afterId() {
        return afterId;
    }

    /** The exact identifier, or null for any. */
    public @Nullable String identifier() {
        return identifier;
    }

    /** The exact reference, or null for any. */
    public @Nullable String reference() {
        return reference;
    }

    /** Any of these outcomes; empty for any outcome. */
    public Set<Outcome> outcomes() {
        return outcomes;
    }

    /** A header the task was pushed with, which must have {@link #headerValue()}; null for any. */
    public @Nullable String headerName() {
        return headerName;
    }

    /** The header's value; set exactly when {@link #headerName()} is. */
    public @Nullable String headerValue() {
        return headerValue;
    }

    /** Pushed at or after this time, or null for open. */
    public @Nullable Instant createdFrom() {
        return createdFrom;
    }

    /** Pushed before this time, or null for open. */
    public @Nullable Instant createdUntil() {
        return createdUntil;
    }

    /** Finished at or after this time, or null for open. */
    public @Nullable Instant completedFrom() {
        return completedFrom;
    }

    /** Finished before this time, or null for open. */
    public @Nullable Instant completedUntil() {
        return completedUntil;
    }

    /** The error's type, or its message if it has none, or null for any. */
    public @Nullable String error() {
        return error;
    }

    /** Only these tasks; null for all. */
    public FinishedQuery withIds(@Nullable Collection<Long> taskIds) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Only tasks after this id: the next page, after the last id of this one. */
    public FinishedQuery after(long id) {
        return new FinishedQuery(taskIds, id, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Only tasks with this identifier; null for any. */
    public FinishedQuery withIdentifier(@Nullable String identifier) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Only tasks with this reference; null for any. */
    public FinishedQuery withReference(@Nullable String reference) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Tasks that finished with any of these outcomes; none for any outcome. */
    public FinishedQuery inOutcomes(Collection<Outcome> outcomes) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, Set.copyOf(outcomes), headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Tasks that finished with any of these outcomes; none for any outcome. */
    public FinishedQuery inOutcomes(Outcome... outcomes) {
        return inOutcomes(List.of(outcomes));
    }

    /** Tasks pushed with this header and value; nulls for any. */
    public FinishedQuery withHeader(@Nullable String name, @Nullable String value) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, name, value,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Tasks pushed in this time range: from inclusive, until exclusive, either null for open. */
    public FinishedQuery createdBetween(@Nullable Instant from, @Nullable Instant until) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            from, until, completedFrom, completedUntil, error);
    }

    /** Tasks that finished in this time range: from inclusive, until exclusive, either null for open. */
    public FinishedQuery completedBetween(@Nullable Instant from, @Nullable Instant until) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, from, until, error);
    }

    /** Only tasks with this error, its type or its message; null for any. */
    public FinishedQuery withError(@Nullable String error) {
        return new FinishedQuery(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Whether a task with these values matches the query, ids and paging included. */
    public boolean matches(long id, String identifier, @Nullable String reference, Outcome outcome, Map<String, String> headers,
                           Instant createdAt, @Nullable String error, Instant completedAt) {
        return id > afterId
            && (taskIds == null || taskIds.contains(id))
            && (this.identifier == null || this.identifier.equals(identifier))
            && (this.reference == null || this.reference.equals(reference))
            && (outcomes.isEmpty() || outcomes.contains(outcome))
            && (headerName == null || Objects.equals(headers.get(headerName), headerValue))
            && (createdFrom == null || !createdAt.isBefore(createdFrom))
            && (createdUntil == null || createdAt.isBefore(createdUntil))
            && (completedFrom == null || !completedAt.isBefore(completedFrom))
            && (completedUntil == null || completedAt.isBefore(completedUntil))
            && (this.error == null || this.error.equals(error));
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof FinishedQuery that
            && Objects.equals(taskIds, that.taskIds)
            && afterId == that.afterId
            && Objects.equals(identifier, that.identifier)
            && Objects.equals(reference, that.reference)
            && outcomes.equals(that.outcomes)
            && Objects.equals(headerName, that.headerName)
            && Objects.equals(headerValue, that.headerValue)
            && Objects.equals(createdFrom, that.createdFrom)
            && Objects.equals(createdUntil, that.createdUntil)
            && Objects.equals(completedFrom, that.completedFrom)
            && Objects.equals(completedUntil, that.completedUntil)
            && Objects.equals(error, that.error);
    }

    @Override
    public int hashCode() {
        return Objects.hash(taskIds, afterId, identifier, reference, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    @Override
    public String toString() {
        return "FinishedQuery[taskIds=" + taskIds + ", afterId=" + afterId + ", identifier=" + identifier
            + ", reference=" + reference + ", outcomes=" + outcomes + ", headerName=" + headerName
            + ", headerValue=" + headerValue + ", createdFrom=" + createdFrom + ", createdUntil=" + createdUntil
            + ", completedFrom=" + completedFrom + ", completedUntil=" + completedUntil + ", error=" + error + "]";
    }
}
