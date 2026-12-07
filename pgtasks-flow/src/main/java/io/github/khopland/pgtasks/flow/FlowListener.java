package io.github.khopland.pgtasks.flow;

import java.time.Instant;

/**
 * Told what runs do on this node, for metrics and logs: {@code pgtasks-micrometer}'s
 * {@code FlowMetrics} is one. Add one with {@link Flows#listener}. Each method is called on the
 * thread of the activation, after what it reports has committed; keep them quick. One that throws
 * is logged and changes nothing.
 *
 * <p>Each activation runs as the handler of a driver task, so the engine's own observations
 * (task timers, tracing spans) cover activations as they cover any task.
 */
public interface FlowListener {

    /**
     * An activation of a run starts, with this many events of its journal to replay.
     *
     * @param run      the run, as the activation took it
     * @param replayed how many events its journal has
     */
    default void activated(RunView run, int replayed) {
    }

    /**
     * A step of the run was journaled: it returned, or failed after its last attempt.
     *
     * @param run  the run, as its activation took it
     * @param step the event: {@link EventView#failed()}, {@link EventView#attempts()}, and the time
     *             from its {@link EventView#startedAt()} to its {@link EventView#finishedAt()}
     */
    default void step(RunView run, EventView step) {
    }

    /**
     * The run moved to a status as an activation ended, or by an operator: waiting,
     * compensating, or one where an operator has to act or it is over.
     *
     * @param run    the run, as it was before
     * @param status what it is now
     * @param at     when it moved
     */
    default void settled(RunView run, RunStatus status, Instant at) {
    }
}
