package io.github.khopland.pgtasks.admin;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Which tasks of every topic, unfinished and finished alike: those with a reference, an
 * identifier, or both, newest (highest id) first. Page with {@link #before(long)}: the next page
 * is the tasks with a lower id than the last one shown.
 *
 * <p>A search names a reference or an identifier, so the store finds them by its per-topic
 * indexes instead of reading every topic's history.
 */
public final class TaskSearch {

    private final @Nullable String identifier;
    private final @Nullable String reference;
    private final long beforeId;

    private TaskSearch(@Nullable String identifier, @Nullable String reference, long beforeId) {
        if (identifier == null && reference == null) {
            throw new IllegalArgumentException("A search names a reference, an identifier, or both");
        }
        if (beforeId < 1) {
            throw new IllegalArgumentException("before is a task id, at least 1, not " + beforeId);
        }
        this.identifier = identifier;
        this.reference = reference;
        this.beforeId = beforeId;
    }

    /** The tasks with this reference, in any topic. */
    public static TaskSearch byReference(String reference) {
        return new TaskSearch(null, Objects.requireNonNull(reference, "reference"), Long.MAX_VALUE);
    }

    /** The tasks with this identifier, in any topic. */
    public static TaskSearch byIdentifier(String identifier) {
        return new TaskSearch(Objects.requireNonNull(identifier, "identifier"), null, Long.MAX_VALUE);
    }

    /** Narrowed to this identifier too; null for any (if there is a reference). */
    public TaskSearch withIdentifier(@Nullable String identifier) {
        return new TaskSearch(identifier, reference, beforeId);
    }

    /** Narrowed to this reference too; null for any (if there is an identifier). */
    public TaskSearch withReference(@Nullable String reference) {
        return new TaskSearch(identifier, reference, beforeId);
    }

    /** Only tasks with a lower id: the page after the one that ended at {@code taskId}. */
    public TaskSearch before(long taskId) {
        return new TaskSearch(identifier, reference, taskId);
    }

    /** The exact identifier, or null for any. */
    public @Nullable String identifier() {
        return identifier;
    }

    /** The exact reference, or null for any. */
    public @Nullable String reference() {
        return reference;
    }

    /** Only tasks with a lower id; {@link Long#MAX_VALUE} for the first page. */
    public long beforeId() {
        return beforeId;
    }

    /** Whether a task with these values is one this search finds. */
    public boolean matches(long taskId, String identifier, @Nullable String reference) {
        return taskId < beforeId
            && (this.identifier == null || this.identifier.equals(identifier))
            && (this.reference == null || this.reference.equals(reference));
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof TaskSearch that
            && Objects.equals(identifier, that.identifier)
            && Objects.equals(reference, that.reference)
            && beforeId == that.beforeId;
    }

    @Override
    public int hashCode() {
        return Objects.hash(identifier, reference, beforeId);
    }

    @Override
    public String toString() {
        return "TaskSearch[identifier=" + identifier + ", reference=" + reference
            + (beforeId == Long.MAX_VALUE ? "" : ", before=" + beforeId) + "]";
    }
}
