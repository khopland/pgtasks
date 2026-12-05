package io.github.khopland.pgtasks.recurring;

import java.util.List;
import java.util.Objects;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Pushed;
import io.github.khopland.pgtasks.TaskWriter;
import io.github.khopland.pgtasks.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * A task pushed on a cron schedule, declared to {@link Recurring}.
 *
 * <pre>
 * Schedule.of(REPORTS, "nightly", Cron.parse("0 2 * * *", ZoneId.of("Europe/Oslo")), new ReportRequest("daily"))
 * </pre>
 *
 * @param <T> the pushed task's payload type
 */
public final class Schedule<T> {

    /** Maximum number of characters in a schedule name. */
    public static final int MAX_NAME_LENGTH = 200;

    private final TopicRef<T> topic;
    private final String name;
    private final Cron cron;
    private final String identifier;
    private final T payload;
    private final Insertion insertion;

    private Schedule(TopicRef<T> topic, String name, Cron cron, String identifier, T payload, Insertion insertion) {
        this.topic = Objects.requireNonNull(topic, "topic");
        this.name = Objects.requireNonNull(name, "name");
        this.cron = Objects.requireNonNull(cron, "cron");
        this.identifier = Objects.requireNonNull(identifier, "identifier");
        this.payload = Objects.requireNonNull(payload, "payload");
        this.insertion = Objects.requireNonNull(insertion, "insertion");
        if (name.isBlank() || name.length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException("A schedule's name is 1 to " + MAX_NAME_LENGTH + " characters, not '" + name + "'");
        }
        // Checks the identifier as a push would, so a bad one fails the build rather than every run.
        Creation.of(identifier, payload);
    }

    /** Pushes {@code payload} with the schedule's name as its identifier, superseding a run still waiting. */
    public static <T> Schedule<T> of(TopicRef<T> topic, String name, Cron cron, T payload) {
        return new Schedule<>(topic, name, cron, name, payload, Insertion.SUPERSEDE);
    }

    /** The topic this schedule pushes to. */
    public TopicRef<T> topic() {
        return topic;
    }

    /** What tells this schedule apart from the topic's other schedules, at most {@value #MAX_NAME_LENGTH} characters. */
    public String name() {
        return name;
    }

    /** The cron expression and time zone. */
    public Cron cron() {
        return cron;
    }

    /** The pushed task's identifier, the same every run; the name unless set. */
    public String identifier() {
        return identifier;
    }

    /** The pushed task's payload, the same every run. */
    public T payload() {
        return payload;
    }

    /** How each push treats an earlier run still waiting; {@link Insertion#SUPERSEDE} unless set. */
    public Insertion insertion() {
        return insertion;
    }

    /** Pushes each run with this identifier instead of the schedule's name. */
    public Schedule<T> withIdentifier(String identifier) {
        return new Schedule<>(topic, name, cron, identifier, payload, insertion);
    }

    /** {@link Insertion#APPEND} keeps every run, even when an earlier one hasn't run yet. */
    public Schedule<T> withInsertion(Insertion insertion) {
        return new Schedule<>(topic, name, cron, identifier, payload, insertion);
    }

    StoredSchedules.Key key() {
        return new StoredSchedules.Key(topic.name(), name);
    }

    List<Pushed> pushTo(TaskWriter writer) {
        return writer.push(topic, insertion, List.of(Creation.of(identifier, payload)));
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof Schedule<?> that
            && topic.equals(that.topic)
            && name.equals(that.name)
            && cron.equals(that.cron)
            && identifier.equals(that.identifier)
            && payload.equals(that.payload)
            && insertion == that.insertion;
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, name, cron, identifier, payload, insertion);
    }

    @Override
    public String toString() {
        return name + " (" + topic.name() + ", " + cron + ")";
    }
}
