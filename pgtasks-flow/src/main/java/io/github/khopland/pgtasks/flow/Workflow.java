package io.github.khopland.pgtasks.flow;

import org.jspecify.annotations.Nullable;

/**
 * A business process as plain Java: {@link #run} is called at the start of a run and again on
 * every activation after it, replaying what the {@link Flow} journaled, so it must make the same
 * {@code Flow} calls in the same order each time. Do side effects in steps, and read time,
 * randomness and ids through the flow; see {@link Flow}.
 *
 * <pre>{@code
 * final class OrderFlow implements Workflow<OrderRequest, OrderResult> {
 *     public OrderResult run(Flow flow, OrderRequest order) {
 *         Reservation stock = flow.transact("reserve", tx -> inventory.reserve(tx, order));
 *         Payment payment = flow.call("charge", key -> payments.charge(order, key));
 *         return new OrderResult(payment.id(), stock.id());
 *     }
 * }
 * }</pre>
 *
 * @param <I> what a run is started with
 * @param <O> what a run that completes returns
 */
@FunctionalInterface
public interface Workflow<I, O> {

    /**
     * Runs the workflow, or replays it up to where it stopped and goes on from there. What it
     * returns completes the run; what it throws fails it.
     */
    @Nullable O run(Flow flow, I input) throws Exception;
}
