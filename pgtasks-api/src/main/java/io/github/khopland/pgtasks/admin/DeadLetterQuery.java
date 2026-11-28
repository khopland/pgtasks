package io.github.khopland.pgtasks.admin;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Which dead letters: some by id or all, after an id (for paging, and so that reviving in
 * batches never meets a task twice), with an error (its type, or its message if it has none,
 * as the failing groups do), first failed in a time range. Null means any.
 *
 * @param taskIds     these dead letters only, or null for all
 * @param afterId     only dead letters with a higher id; 0 for the first page
 * @param error       the error's type, or its message if it has none
 * @param failedFrom  first failed at or after this time
 * @param failedUntil first failed before this time
 */
public record DeadLetterQuery(@Nullable Collection<Long> taskIds, long afterId, @Nullable String error, @Nullable Instant failedFrom,
                              @Nullable Instant failedUntil) {

    /** Every dead letter of the topic. */
    public static final DeadLetterQuery ALL = new DeadLetterQuery(null, 0, null, null, null);

    public DeadLetterQuery {
        taskIds = taskIds == null ? null : List.copyOf(taskIds);
    }

    /** These dead letters. */
    public static DeadLetterQuery ids(Collection<Long> taskIds) {
        return new DeadLetterQuery(Objects.requireNonNull(taskIds, "taskIds"), 0, null, null, null);
    }

    /** Only dead letters after this id: the next page, after the last id of this one. */
    public DeadLetterQuery after(long id) {
        return new DeadLetterQuery(taskIds, id, error, failedFrom, failedUntil);
    }

    /** Only dead letters with this error, its type or its message; null for any. */
    public DeadLetterQuery withError(@Nullable String error) {
        return new DeadLetterQuery(taskIds, afterId, error, failedFrom, failedUntil);
    }

    /** Only dead letters that first failed in this time range: from inclusive, until exclusive, either null for open. */
    public DeadLetterQuery failedBetween(@Nullable Instant from, @Nullable Instant until) {
        return new DeadLetterQuery(taskIds, afterId, error, from, until);
    }
}
