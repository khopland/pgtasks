package com.example.orders;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Objects;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.engine.TaskConfigurer;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.web.FeedItem;
import io.github.khopland.pgtasks.feed.web.WebFeedSource;
import io.github.khopland.pgtasks.flow.Flows;

import com.example.orders.ShippingTasks.OrderStates;
import com.example.orders.Topics.Delivered;
import com.example.orders.Topics.Notice;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static com.example.orders.Topics.DELIVERED;
import static com.example.orders.Topics.NOTIFY;

/**
 * Reads the carrier's tracking feed, a JSON Feed of deliveries, into {@code orders.delivered}: one
 * node at a time reads it, and each delivery's task is pushed in the transaction that moves the
 * feed's cursor, so none is lost or pushed twice. The handler records when the parcel arrived and
 * tells the customer.
 */
@Configuration
class DeliveryTasks {

    /** The feed's name: its cursor, view and gauges go by it, and its settings are pgtasks.topics.feed.carrier.*. */
    static final String FEED = "carrier";

    /**
     * The carrier's documents hold 500 deliveries each, newest first. A read walks back at most 20
     * of them, 10,000 deliveries, to find where it left off: a longer backlog, such as after a
     * long outage of the carrier, would be a gap, logged, and its deliveries never read.
     */
    @Bean
    WebFeedSource carrierFeed(@Value("${orders.partners.url:http://localhost:9090}") URI base,
                              @Value("${orders.partners.timeout:2s}") Duration timeout) {
        return WebFeedSource.builder(base.resolve("/tracking/feed.json")).timeout(timeout).maxPages(20).build();
    }

    @Bean
    Feeds feeds(WebFeedSource carrierFeed) {
        return Feeds.of(carrier(carrierFeed));
    }

    /** The feed, from any source of the carrier's items: the web feed here, a {@code MemoryFeed} in tests. */
    static <C> Feed<FeedItem, C> carrier(CursorSource<FeedItem, C> source) {
        return Feed.builder(FEED, source)
            .into(DELIVERED, DeliveryTasks::delivered)
            .pollInterval(Duration.ofSeconds(1))
            .build();
    }

    /**
     * A delivery becomes a task for its order; whatever else the carrier publishes is skipped. The
     * dedup key is the item's id, so replaying a range of the feed pushes nothing twice.
     */
    static Creation<Delivered> delivered(FeedItem item) {
        JsonNode carrier = JsonMapper.shared().readTree(item.raw()).path("_carrier");
        JsonNode event = carrier.get("event");
        JsonNode orderId = carrier.get("orderId");
        if (event == null || orderId == null || !"delivered".equals(event.asString())) {
            return null;
        }
        JsonNode tracking = carrier.get("tracking");
        Delivered delivered = new Delivered(orderId.asString(), tracking == null ? "" : tracking.asString(), item.time());
        return Creation.of(delivered.orderId(), delivered).withDedupKey("delivered:" + item.id());
    }

    @Bean
    TaskConfigurer deliveries(StagedWrites writes, OrderStates orders, ObjectProvider<Flows> flows) {
        return deliveryHandler(writes, orders, flows.getIfAvailable());
    }

    /** With flows, each delivery is also a signal to its order's run, which waits for it. */
    static TaskConfigurer deliveryHandler(StagedWrites writes, OrderStates orders, Flows flows) {
        return tasks -> tasks.topic(DELIVERED, batch -> {
            StagedWrites.Staged staged = batch.resource(writes);
            return batch.decideConcurrently(16, work -> {
                Delivered delivered = Objects.requireNonNull(work.payload());
                String id = delivered.orderId();
                String customer = orders.customer(id);
                if (customer == null) {
                    return Decision.filtered("not one of our orders");
                }
                staged.add(work.task(), "UPDATE orders SET delivered_at = ?, updated_at = now() WHERE id = ? AND delivered_at IS NULL",
                    OffsetDateTime.ofInstant(delivered.at(), ZoneOffset.UTC), id);
                work.push(NOTIFY, Insertion.APPEND, Creation.of(customer, new Notice(id, customer, "delivered"))
                    .withDedupKey("notify:" + id + ":delivered"));
                if (flows != null) {
                    // Not in the task's completion: a handler has no way to signal in it. Sent before the
                    // completion commits, once per order by its dedup key, so a task run twice signals once.
                    flows.independently().signal(OrderWorkflow.ORDER, id, OrderWorkflow.DELIVERED, delivered, "delivered:" + id);
                }
                return Decision.success();
            });
        }, options -> options
            .resources(writes)
            .concurrency(2)
            .batchSize(64));
    }
}
