package com.example.orders;

import java.time.Instant;

import io.github.khopland.pgtasks.TopicRef;

/**
 * Every topic of the order flow:
 *
 * <pre>
 * POST /orders ──► orders.payment
 *              ├─► orders.stock
 *              └─► orders.ship (waits with later() until the order is paid and reserved)
 *                       └─► customer.notify (shipped; feedback request 30 s later)
 * carrier's tracking feed (feed "carrier") ──► orders.delivered ──► customer.notify (delivered)
 * declined payment ──► orders.ship (REPLACE: cancel, releases the stock) ──► customer.notify (declined)
 * </pre>
 */
public final class Topics {

    /** What the payment and stock steps need to know about an order. */
    public record OrderRef(String orderId, String customerId, long amountCents) {
    }

    public enum Step {
        /** The order's own shipping task: it waits until payment and stock are done. */
        SHIP,
        /** Payment was declined: release the stock and tell the customer. */
        CANCEL
    }

    public record ShipRequest(String orderId, String customerId, Step step) {
    }

    public record Notice(String orderId, String customerId, String kind) {
    }

    /** The carrier says an order's parcel arrived. */
    public record Delivered(String orderId, String tracking, Instant at) {
    }

    public record Reconcile(int olderThanMinutes) {
    }

    public static final TopicRef<OrderRef> PAYMENT = TopicRef.of("orders.payment", OrderRef.class);
    public static final TopicRef<OrderRef> STOCK = TopicRef.of("orders.stock", OrderRef.class);
    public static final TopicRef<ShipRequest> SHIP = TopicRef.of("orders.ship", ShipRequest.class);
    public static final TopicRef<Delivered> DELIVERED = TopicRef.of("orders.delivered", Delivered.class);
    public static final TopicRef<Notice> NOTIFY = TopicRef.of("customer.notify", Notice.class);
    public static final TopicRef<Reconcile> RECONCILE = TopicRef.of("orders.reconcile", Reconcile.class);

    private Topics() {
    }
}
