package io.github.khopland.pgtasks;

import java.util.Objects;
import java.util.OptionalLong;

import org.jspecify.annotations.Nullable;

/** The result of pushing one creation. */
public final class Pushed {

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

    private final String identifier;
    private final Status status;
    private final @Nullable Long id;

    /**
     * Creates a push result.
     *
     * @param identifier the creation's identifier
     * @param status     what happened to it
     * @param id         the task's id (new, or updated in place for {@link Status#COALESCED});
     *                   absent for a {@link Status#DUPLICATE} or {@link Status#PENDING}
     */
    public Pushed(String identifier, Status status, @Nullable Long id) {
        this.identifier = Objects.requireNonNull(identifier, "identifier");
        this.status = Objects.requireNonNull(status, "status");
        this.id = id;
    }

    /** The creation's identifier. */
    public String identifier() {
        return identifier;
    }

    /** What happened to the creation. */
    public Status status() {
        return status;
    }

    /** The task's id, or null for {@link Status#DUPLICATE} or {@link Status#PENDING}. */
    public @Nullable Long id() {
        return id;
    }

    /** The task's id, if one was stored or coalesced. */
    public OptionalLong findId() {
        return id == null ? OptionalLong.empty() : OptionalLong.of(id);
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Pushed that
            && identifier.equals(that.identifier)
            && status == that.status
            && Objects.equals(id, that.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(identifier, status, id);
    }

    @Override
    public String toString() {
        return "Pushed[identifier=" + identifier + ", status=" + status + ", id=" + id + "]";
    }
}
