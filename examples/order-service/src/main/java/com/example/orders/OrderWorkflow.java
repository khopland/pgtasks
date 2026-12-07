package com.example.orders;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Optional;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Tasks;
import io.github.khopland.pgtasks.flow.Flow;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.SignalRef;
import io.github.khopland.pgtasks.flow.StepFailedException;
import io.github.khopland.pgtasks.flow.StepOptions;
import io.github.khopland.pgtasks.flow.Workflow;
import io.github.khopland.pgtasks.flow.WorkflowRef;
import io.github.khopland.pgtasks.flow.WorkflowRegistration;

import com.example.orders.Partners.Declined;
import com.example.orders.Partners.Throttled;
import com.example.orders.Partners.Unavailable;
import com.example.orders.Topics.Delivered;
import com.example.orders.Topics.Notice;
import com.example.orders.Topics.OrderRef;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

import static com.example.orders.Topics.NOTIFY;

/**
 * The profile {@code flow}: the order as one workflow ({@code pgtasks-flow}) instead of the
 * payment, stock and ship tasks that wait for each other. The same partners, tables and
 * notifications, so {@code scripts/verify.sh} checks it the same way.
 *
 * <pre>
 * reserve (transact) ─► charge (call) ─┬─ declined ─► cancel (transact: release, CANCELLED, tell)
 *                                      └─ paid (transact) ─► ship (call) ─► shipped (transact: tell)
 *                                                                          ─► await "delivered" (from the carrier's feed)
 * </pre>
 *
 * Every write to our tables is a {@code transact} step, committed exactly once with its checkpoint,
 * and the notifications it pushes commit with it. Partner calls are {@code call} steps with a key
 * that is the same on every attempt. A carrier that rejects a shipment fails the run: an operator
 * fixes the cause and retries it from that step in the dashboard's Workflow runs.
 */
@Configuration
@Profile("flow")
class OrderWorkflow {

    static final WorkflowRef<OrderRef, String> ORDER = WorkflowRef.of("order", OrderRef.class, String.class);
    static final SignalRef<Delivered> DELIVERED = SignalRef.of("delivered", Delivered.class);

    /** Partners that are down or throttle are tried again for up to about half an hour; a refusal is final. */
    static final StepOptions PARTNER = StepOptions.DEFAULT.attempts(40).backoff(Duration.ofSeconds(2), Duration.ofMinutes(1))
        .retryOn(failure -> failure instanceof Unavailable || failure instanceof Throttled);

    @Bean
    WorkflowRegistration<OrderRef, String> orderFlow(Partners partners, Tasks tasks) {
        return Flows.register(ORDER, workflow(partners, tasks), options -> options.concurrency(16));
    }

    static Workflow<OrderRef, String> workflow(Partners partners, Tasks tasks) {
        return (flow, order) -> {
            String id = order.orderId();
            flow.transact("reserve", connection -> {
                update(connection, StockTasks.RESERVE, id);
                update(connection, "UPDATE orders SET reserved_at = now(), updated_at = now() WHERE id = ?", id);
                return "reserved";
            });
            String payment;
            try {
                payment = flow.call("charge", PARTNER, key -> partners.pay(id, order.amountCents(), key));
            } catch (StepFailedException failed) {
                if (!failed.errorType().equals(Declined.class.getName())) {
                    throw failed;
                }
                return cancel(flow, tasks, order);
            }
            flow.transact("paid", connection -> update(connection, """
                UPDATE orders SET status = 'PAID', payment_ref = ?, paid_at = now(), updated_at = now() WHERE id = ?""", payment, id));
            String tracking = flow.call("ship", PARTNER, key -> partners.ship(id, key));
            flow.transact("shipped", connection -> {
                update(connection, "UPDATE orders SET status = 'SHIPPED', tracking = ?, shipped_at = now(), updated_at = now() WHERE id = ?",
                    tracking, id);
                tasks.on(connection).push(NOTIFY, Insertion.APPEND, Creation.of(order.customerId(), new Notice(id, order.customerId(), "shipped"))
                    .withDedupKey("notify:" + id + ":shipped"));
                tasks.on(connection).push(NOTIFY, Insertion.APPEND, Creation.of(order.customerId(), new Notice(id, order.customerId(), "feedback"))
                    .withDelay(Duration.ofSeconds(30)).withDedupKey("notify:" + id + ":feedback"));
                return "shipped";
            });
            // The carrier's tracking feed tells us when it arrived (DeliveryTasks); after two weeks, we stop waiting.
            Optional<Delivered> delivered = flow.await(DELIVERED, Duration.ofDays(14));
            return delivered.map(parcel -> "delivered " + parcel.at()).orElse("shipped " + tracking + ", no delivery seen");
        };
    }

    private static String cancel(Flow flow, Tasks tasks, OrderRef order) {
        String id = order.orderId();
        return flow.transact("cancel", connection -> {
            update(connection, ShippingTasks.RELEASE, id);
            update(connection, "UPDATE orders SET status = 'CANCELLED', updated_at = now() WHERE id = ?", id);
            tasks.on(connection).push(NOTIFY, Insertion.APPEND, Creation.of(order.customerId(), new Notice(id, order.customerId(), "declined"))
                .withDedupKey("notify:" + id + ":declined"));
            return "declined";
        });
    }

    private static String update(Connection connection, String sql, Object... parameters) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (int index = 0; index < parameters.length; index++) {
                statement.setObject(index + 1, parameters[index]);
            }
            statement.executeUpdate();
        }
        return sql;
    }
}
