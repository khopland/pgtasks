package io.github.khopland.pgtasks;

import java.util.OptionalLong;

import org.jspecify.annotations.Nullable;

/**
 * The result of pushing one creation.
 *
 * @param identifier the creation's identifier
 * @param status     what happened to it
 * @param id         the task's id (new, or updated in place for {@link Status#COALESCED}); absent
 *                   for a {@link Status#DUPLICATE} or {@link Status#PENDING}
 */
public record Pushed(String identifier, Status status, @Nullable Long id) {

    /** What a push did with one creation. */
    public enum Status {
        /** Stored and queued. */
        QUEUED,
        /** Updated an existing waiting task for the same identifier in place. */
        COALESCED,
        /** Stored as redundant, because a later creation in the same push has the same identifier. */
        REDUNDANT,
        /** Not stored, because an unfinished task with the same dedup key already exists. */
        DUPLICATE,
        /**
         * Held back until the surrounding transaction commits, and dropped if it rolls back. Happens
         * with a store that keeps its tasks outside the application's database, such as the
         * in-memory store; the outcome is only known after the commit, and a failure then, such
         * as an extension's push hook refusing it, is logged and thrown after the commit, not here.
         */
        PENDING
    }

    /** The task's id, if one was stored or coalesced. */
    public OptionalLong findId() {
        return id == null ? OptionalLong.empty() : OptionalLong.of(id);
    }
}
