package io.github.khopland.pgtasks.admin;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.Collection;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.pgtasks.Outcome;

import org.jspecify.annotations.Nullable;

/**
 * Which finished tasks of a topic to read: some by id or all, ordered newest-first (the default)
 * or oldest-first, paged by keyset {@link Cursor}, and narrowed by identifier, reference, group, outcome,
 * one header's value, when they were pushed, when they completed, and their last error. Every
 * condition that is set must hold; {@code null}, or an empty outcome set, means any.
 */
public final class FinishedQuery {

    /** Order in which finished tasks are returned and paged. */
    public enum Order {
        /** Most recently completed first: {@code (completedAt DESC, id DESC)}. */
        NEWEST_FIRST("newest"),
        /** Earliest completed first: {@code (completedAt ASC, id ASC)}. */
        OLDEST_FIRST("oldest");

        private final String label;

        Order(String label) {
            this.label = label;
        }

        /** Short label used in HTTP query parameters and responses: {@code newest} or {@code oldest}. */
        public String label() {
            return label;
        }

        /** Parses {@code newest}, {@code oldest}, {@code newest_first}, or {@code oldest_first} (case-insensitive). */
        public static Order of(String value) {
            String normalized = Objects.requireNonNull(value, "value").strip().toLowerCase(Locale.ROOT);
            return switch (normalized) {
                case "newest", "newest_first", "desc" -> NEWEST_FIRST;
                case "oldest", "oldest_first", "asc" -> OLDEST_FIRST;
                default -> throw new IllegalArgumentException("Unknown order '" + value + "': newest or oldest");
            };
        }
    }

    /**
     * Keyset pagination cursor pointing to the last finished task of a page by its
     * {@code (completedAt, id)} position. Encodes to an opaque URL-safe string for HTTP APIs.
     */
    public static final class Cursor {

        private final Instant completedAt;
        private final long id;

        private Cursor(Instant completedAt, long id) {
            this.completedAt = Objects.requireNonNull(completedAt, "completedAt");
            this.id = id;
        }

        /** Creates a cursor at the given completion timestamp and task id. */
        public static Cursor of(Instant completedAt, long id) {
            return new Cursor(completedAt, id);
        }

        /** Creates a cursor from a finished {@link TaskView}. */
        public static Cursor of(TaskView task) {
            Objects.requireNonNull(task, "task");
            Instant completedAt = task.completedAt();
            if (completedAt == null) {
                throw new IllegalArgumentException("Task " + task.id() + " has no completedAt timestamp");
            }
            return new Cursor(completedAt, task.id());
        }

        /** Encodes this cursor as an opaque URL-safe token. */
        public String encode() {
            String raw = completedAt.getEpochSecond() + "." + completedAt.getNano() + ":" + id;
            return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        }

        /** Decodes a token previously returned by {@link #encode()}. */
        public static Cursor decode(String token) {
            Objects.requireNonNull(token, "token");
            String trimmed = token.strip();
            if (trimmed.isEmpty()) {
                throw new IllegalArgumentException("Invalid cursor");
            }
            try {
                String raw = new String(Base64.getUrlDecoder().decode(trimmed), StandardCharsets.UTF_8);
                int colon = raw.indexOf(':');
                int dot = raw.indexOf('.');
                if (dot < 1 || colon <= dot + 1 || colon >= raw.length() - 1) {
                    throw new IllegalArgumentException("Invalid cursor");
                }
                long seconds = Long.parseLong(raw.substring(0, dot));
                int nanos = Integer.parseInt(raw.substring(dot + 1, colon));
                if (nanos < 0 || nanos > 999_999_999) {
                    throw new IllegalArgumentException("Invalid cursor");
                }
                long id = Long.parseLong(raw.substring(colon + 1));
                return new Cursor(Instant.ofEpochSecond(seconds, nanos), id);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("Invalid cursor", e);
            }
        }

        /** The cursor's completion timestamp. */
        public Instant completedAt() {
            return completedAt;
        }

        /** The cursor's task id tie-breaker. */
        public long id() {
            return id;
        }

        @Override
        public boolean equals(@Nullable Object other) {
            return other instanceof Cursor that && completedAt.equals(that.completedAt) && id == that.id;
        }

        @Override
        public int hashCode() {
            return Objects.hash(completedAt, id);
        }

        @Override
        public String toString() {
            return "Cursor[completedAt=" + completedAt + ", id=" + id + "]";
        }
    }

    /** Every finished task of the topic, newest first. */
    public static final FinishedQuery ALL = new FinishedQuery(
        null, Order.NEWEST_FIRST, null, null, null, null, Set.of(), null, null, null, null, null, null, null);

    private final @Nullable List<Long> taskIds;
    private final Order order;
    private final @Nullable Cursor cursor;
    private final @Nullable String identifier;
    private final @Nullable String reference;
    private final @Nullable String group;
    private final Set<Outcome> outcomes;
    private final @Nullable String headerName;
    private final @Nullable String headerValue;
    private final @Nullable Instant createdFrom;
    private final @Nullable Instant createdUntil;
    private final @Nullable Instant completedFrom;
    private final @Nullable Instant completedUntil;
    private final @Nullable String error;

    private FinishedQuery(@Nullable Collection<Long> taskIds, Order order, @Nullable Cursor cursor,
                          @Nullable String identifier, @Nullable String reference, @Nullable String group, Set<Outcome> outcomes,
                          @Nullable String headerName, @Nullable String headerValue,
                          @Nullable Instant createdFrom, @Nullable Instant createdUntil,
                          @Nullable Instant completedFrom, @Nullable Instant completedUntil, @Nullable String error) {
        this.taskIds = taskIds == null ? null : List.copyOf(taskIds);
        this.order = Objects.requireNonNull(order, "order");
        this.cursor = cursor;
        this.identifier = identifier;
        this.reference = reference;
        this.group = group;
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

    /** These tasks, if they are finished (newest first). */
    public static FinishedQuery ids(Collection<Long> taskIds) {
        return ALL.withIds(Objects.requireNonNull(taskIds, "taskIds"));
    }

    /** These tasks only, or {@code null} for all. */
    public @Nullable List<Long> taskIds() {
        return taskIds;
    }

    /** Sort order for results and cursor comparison; {@link Order#NEWEST_FIRST} by default. */
    public Order order() {
        return order;
    }

    /** Keyset position after which the next page begins, or {@code null} for the first page. */
    public @Nullable Cursor cursor() {
        return cursor;
    }

    /** The exact identifier, or {@code null} for any. */
    public @Nullable String identifier() {
        return identifier;
    }

    /** The exact reference, or {@code null} for any. */
    public @Nullable String reference() {
        return reference;
    }

    /** The exact group, or {@code null} for any. */
    public @Nullable String group() {
        return group;
    }

    /** Any of these outcomes; empty for any outcome. */
    public Set<Outcome> outcomes() {
        return outcomes;
    }

    /** A header the task was pushed with, which must have {@link #headerValue()}; {@code null} for any. */
    public @Nullable String headerName() {
        return headerName;
    }

    /** The header's value; set exactly when {@link #headerName()} is. */
    public @Nullable String headerValue() {
        return headerValue;
    }

    /** Pushed at or after this time, or {@code null} for open. */
    public @Nullable Instant createdFrom() {
        return createdFrom;
    }

    /** Pushed before this time, or {@code null} for open. */
    public @Nullable Instant createdUntil() {
        return createdUntil;
    }

    /** Finished at or after this time, or {@code null} for open. */
    public @Nullable Instant completedFrom() {
        return completedFrom;
    }

    /** Finished before this time, or {@code null} for open. */
    public @Nullable Instant completedUntil() {
        return completedUntil;
    }

    /** The error's type, or its message if it has none, or {@code null} for any. */
    public @Nullable String error() {
        return error;
    }

    /** Only these tasks; {@code null} for all. */
    public FinishedQuery withIds(@Nullable Collection<Long> taskIds) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Returns a copy with the given sort order. */
    public FinishedQuery ordered(Order order) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Most recently completed first ({@link Order#NEWEST_FIRST}). */
    public FinishedQuery newestFirst() {
        return ordered(Order.NEWEST_FIRST);
    }

    /** Earliest completed first ({@link Order#OLDEST_FIRST}). */
    public FinishedQuery oldestFirst() {
        return ordered(Order.OLDEST_FIRST);
    }

    /** Only tasks strictly after this cursor in the query's {@link #order()}; {@code null} for the first page. */
    public FinishedQuery after(@Nullable Cursor cursor) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Only tasks strictly after the given finished task in the query's {@link #order()}. */
    public FinishedQuery after(TaskView lastOfPage) {
        return after(Cursor.of(lastOfPage));
    }

    /** Only tasks with this identifier; {@code null} for any. */
    public FinishedQuery withIdentifier(@Nullable String identifier) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Only tasks of this group, such as one tenant's; {@code null} for any. */
    public FinishedQuery withGroup(@Nullable String group) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Only tasks with this reference; {@code null} for any. */
    public FinishedQuery withReference(@Nullable String reference) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Tasks that finished with any of these outcomes; empty for any outcome. */
    public FinishedQuery inOutcomes(Collection<Outcome> outcomes) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, Set.copyOf(outcomes), headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Tasks that finished with any of these outcomes; none for any outcome. */
    public FinishedQuery inOutcomes(Outcome... outcomes) {
        return inOutcomes(List.of(outcomes));
    }

    /** Tasks pushed with this header and value; nulls for any. */
    public FinishedQuery withHeader(@Nullable String name, @Nullable String value) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, name, value,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Tasks pushed in this time range: from inclusive, until exclusive, either {@code null} for open. */
    public FinishedQuery createdBetween(@Nullable Instant from, @Nullable Instant until) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            from, until, completedFrom, completedUntil, error);
    }

    /** Tasks that finished in this time range: from inclusive, until exclusive, either {@code null} for open. */
    public FinishedQuery completedBetween(@Nullable Instant from, @Nullable Instant until) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, from, until, error);
    }

    /** Only tasks with this error, its type or its message; {@code null} for any. */
    public FinishedQuery withError(@Nullable String error) {
        return new FinishedQuery(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    /** Comparator ordering finished {@link TaskView}s according to {@link #order()}. */
    public Comparator<TaskView> comparator() {
        Comparator<TaskView> ascending = Comparator
            .comparing((TaskView view) -> Objects.requireNonNull(view.completedAt(), "completedAt"))
            .thenComparingLong(TaskView::id);
        return order == Order.NEWEST_FIRST ? ascending.reversed() : ascending;
    }

    /** Whether a finished task with these values matches the query, ids and keyset cursor included. */
    public boolean matches(long id, String identifier, @Nullable String reference, @Nullable String group, Outcome outcome, Map<String, String> headers,
                           Instant createdAt, @Nullable String error, Instant completedAt) {
        return matchesCursor(completedAt, id)
            && (taskIds == null || taskIds.contains(id))
            && (this.identifier == null || this.identifier.equals(identifier))
            && (this.reference == null || this.reference.equals(reference))
            && (this.group == null || this.group.equals(group))
            && (outcomes.isEmpty() || outcomes.contains(outcome))
            && (headerName == null || Objects.equals(headers.get(headerName), headerValue))
            && (createdFrom == null || !createdAt.isBefore(createdFrom))
            && (createdUntil == null || createdAt.isBefore(createdUntil))
            && (completedFrom == null || !completedAt.isBefore(completedFrom))
            && (completedUntil == null || completedAt.isBefore(completedUntil))
            && (this.error == null || this.error.equals(error));
    }

    private boolean matchesCursor(Instant completedAt, long id) {
        if (cursor == null) {
            return true;
        }
        int cmp = completedAt.compareTo(cursor.completedAt());
        if (cmp == 0) {
            cmp = Long.compare(id, cursor.id());
        }
        return order == Order.NEWEST_FIRST ? cmp < 0 : cmp > 0;
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof FinishedQuery that
            && Objects.equals(taskIds, that.taskIds)
            && order == that.order
            && Objects.equals(cursor, that.cursor)
            && Objects.equals(identifier, that.identifier)
            && Objects.equals(reference, that.reference)
            && Objects.equals(group, that.group)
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
        return Objects.hash(taskIds, order, cursor, identifier, reference, group, outcomes, headerName, headerValue,
            createdFrom, createdUntil, completedFrom, completedUntil, error);
    }

    @Override
    public String toString() {
        return "FinishedQuery[taskIds=" + taskIds + ", order=" + order + ", cursor=" + cursor + ", identifier=" + identifier
            + ", reference=" + reference + ", group=" + group + ", outcomes=" + outcomes + ", headerName=" + headerName
            + ", headerValue=" + headerValue + ", createdFrom=" + createdFrom + ", createdUntil=" + createdUntil
            + ", completedFrom=" + completedFrom + ", completedUntil=" + completedUntil + ", error=" + error + "]";
    }
}
