package io.github.khopland.pgtasks.flow;

import java.time.Instant;

import org.jspecify.annotations.Nullable;

/**
 * One event of a run's journal: what a {@link Flow} call returned or threw.
 *
 * @param seq        where the call came in the code's order of calls
 * @param ordinal    the order it was written in
 * @param kind       what kind of call: {@code step}, {@code step_retry} (a step waiting for its next attempt),
 *                   {@code sleep}, {@code await} (waiting for a signal), {@code signal}, {@code timeout},
 *                   {@code now}, {@code uuid}, {@code random}
 * @param name       the step's name, for a step
 * @param result     what it returned, encoded; null for null
 * @param resultType the class it returned, to decode the result with
 * @param errorType  the class of what a failed step threw
 * @param error      the message of what a failed step threw
 * @param attempts   how many times it ran
 * @param startedAt  when its first attempt started
 * @param finishedAt when it was journaled
 */
public record EventView(
    String seq,
    int ordinal,
    String kind,
    @Nullable String name,
    @Nullable String result,
    @Nullable String resultType,
    @Nullable String errorType,
    @Nullable String error,
    int attempts,
    @Nullable Instant startedAt,
    Instant finishedAt) {

    /** Whether it records a step that failed after its last attempt. */
    public boolean failed() {
        return errorType != null;
    }
}
