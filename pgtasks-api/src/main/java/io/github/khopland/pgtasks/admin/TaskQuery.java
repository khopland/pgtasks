package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * Which unfinished tasks of a topic: some by id or all, after an id (for paging, and so that
 * acting in batches never meets a task twice), narrowed by identifier, reference, group, queue state,
 * one header's value, when they were pushed, their last error, and when they first failed. Every
 * condition that is set must hold; null, or no states, means any.
 */
public final class TaskQuery {

    /** Every unfinished task of the topic. */
    public static final TaskQuery ALL = new TaskQuery(null, 0, null, null, null, Set.of(), null, null, null, null, null, null, null);

    private final @Nullable List<Long> taskIds;
    private final long afterId;
    private final @Nullable String identifier;
    private final @Nullable String reference;
    private final @Nullable String group;
    private final Set<QueueState> states;
    private final @Nullable String headerName;
    private final @Nullable String headerValue;
    private final @Nullable Instant createdFrom;
    private final @Nullable Instant createdUntil;
    private final @Nullable String error;
    private final @Nullable Instant failedFrom;
    private final @Nullable Instant failedUntil;

    private TaskQuery(@Nullable Collection<Long> taskIds, long afterId, @Nullable String identifier, @Nullable String reference,
                      @Nullable String group, Set<QueueState> states, @Nullable String headerName, @Nullable String headerValue,
                      @Nullable Instant createdFrom, @Nullable Instant createdUntil,
                      @Nullable String error, @Nullable Instant failedFrom, @Nullable Instant failedUntil) {
        this.taskIds = taskIds == null ? null : List.copyOf(taskIds);
        this.afterId = afterId;
        this.identifier = identifier;
        this.reference = reference;
        this.group = group;
        this.states = states.isEmpty() ? Set.of() : Set.copyOf(EnumSet.copyOf(states));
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
        this.error = error;
        this.failedFrom = failedFrom;
        this.failedUntil = failedUntil;
    }

    /** These tasks, if they are unfinished. */
    public static TaskQuery ids(Collection<Long> taskIds) {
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

    /** The exact group, or null for any. */
    public @Nullable String group() {
        return group;
    }

    /** Any of these states; empty for any state. */
    public Set<QueueState> states() {
        return states;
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

    /** The error's type, or its message if it has none, or null for any. */
    public @Nullable String error() {
        return error;
    }

    /** First failed at or after this time, or null for open. */
    public @Nullable Instant failedFrom() {
        return failedFrom;
    }

    /** First failed before this time, or null for open. */
    public @Nullable Instant failedUntil() {
        return failedUntil;
    }

    /** Only these tasks; null for all. */
    public TaskQuery withIds(@Nullable Collection<Long> taskIds) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Only tasks after this id: the next page, after the last id of this one. */
    public TaskQuery after(long id) {
        return new TaskQuery(taskIds, id, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Only tasks with this identifier; null for any. */
    public TaskQuery withIdentifier(@Nullable String identifier) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Only tasks with this reference; null for any. */
    public TaskQuery withReference(@Nullable String reference) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Only tasks in this group, such as one tenant's; null for any. */
    public TaskQuery withGroup(@Nullable String group) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Tasks in any of these states; none for any state. */
    public TaskQuery inStates(Collection<QueueState> states) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, Set.copyOf(states), headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Tasks in any of these states; none for any state. */
    public TaskQuery inStates(QueueState... states) {
        return inStates(List.of(states));
    }

    /** Tasks pushed with this header and value; nulls for any. */
    public TaskQuery withHeader(@Nullable String name, @Nullable String value) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, name, value, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Tasks pushed in this time range: from inclusive, until exclusive, either null for open. */
    public TaskQuery createdBetween(@Nullable Instant from, @Nullable Instant until) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, from, until,
            error, failedFrom, failedUntil);
    }

    /** Only tasks with this error, its type or its message; null for any. */
    public TaskQuery withError(@Nullable String error) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    /** Only tasks that first failed in this time range: from inclusive, until exclusive, either null for open. */
    public TaskQuery failedBetween(@Nullable Instant from, @Nullable Instant until) {
        return new TaskQuery(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, from, until);
    }

    /** Whether a task in this state, with these values, matches the query, ids and paging included. */
    public boolean matches(long id, String identifier, @Nullable String reference, @Nullable String group, QueueState state, Map<String, String> headers,
                           Instant createdAt, @Nullable String error, @Nullable Instant firstFailedAt) {
        return id > afterId
            && (taskIds == null || taskIds.contains(id))
            && (this.identifier == null || this.identifier.equals(identifier))
            && (this.reference == null || this.reference.equals(reference))
            && (this.group == null || this.group.equals(group))
            && (states.isEmpty() || states.contains(state))
            && (headerName == null || Objects.equals(headers.get(headerName), headerValue))
            && (createdFrom == null || !createdAt.isBefore(createdFrom))
            && (createdUntil == null || createdAt.isBefore(createdUntil))
            && (this.error == null || this.error.equals(error))
            && (failedFrom == null || (firstFailedAt != null && !firstFailedAt.isBefore(failedFrom)))
            && (failedUntil == null || (firstFailedAt != null && firstFailedAt.isBefore(failedUntil)));
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskQuery that
            && Objects.equals(taskIds, that.taskIds)
            && afterId == that.afterId
            && Objects.equals(identifier, that.identifier)
            && Objects.equals(reference, that.reference)
            && Objects.equals(group, that.group)
            && states.equals(that.states)
            && Objects.equals(headerName, that.headerName)
            && Objects.equals(headerValue, that.headerValue)
            && Objects.equals(createdFrom, that.createdFrom)
            && Objects.equals(createdUntil, that.createdUntil)
            && Objects.equals(error, that.error)
            && Objects.equals(failedFrom, that.failedFrom)
            && Objects.equals(failedUntil, that.failedUntil);
    }

    @Override
    public int hashCode() {
        return Objects.hash(taskIds, afterId, identifier, reference, group, states, headerName, headerValue, createdFrom, createdUntil,
            error, failedFrom, failedUntil);
    }

    @Override
    public String toString() {
        return "TaskQuery[taskIds=" + taskIds + ", afterId=" + afterId + ", identifier=" + identifier + ", reference=" + reference
            + ", group=" + group + ", states=" + states + ", headerName=" + headerName + ", headerValue=" + headerValue + ", createdFrom=" + createdFrom
            + ", createdUntil=" + createdUntil + ", error=" + error + ", failedFrom=" + failedFrom + ", failedUntil=" + failedUntil + "]";
    }
}
