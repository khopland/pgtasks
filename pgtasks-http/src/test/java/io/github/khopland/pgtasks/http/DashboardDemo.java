package io.github.khopland.pgtasks.http;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.circuitbreaker.CircuitBreaker;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.test.MemoryFeed;
import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.SignalRef;
import io.github.khopland.pgtasks.flow.WorkflowRef;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;
import io.github.khopland.pgtasks.recurring.Cron;
import io.github.khopland.pgtasks.recurring.Recurring;
import io.github.khopland.pgtasks.recurring.Schedule;
import io.github.khopland.pgtasks.rollup.OutcomeRollup;

/**
 * A dashboard to look at while working on it: an engine on the in-memory store with topics that
 * succeed, retry, dead-letter and wait, two feeds, a workflow and a schedule, and the dashboard at
 * {@code http://127.0.0.1:8085/pgtasks/}. Not a test; run its {@code main} from the test classpath.
 * The dashboard's dev server ({@code npm run dev} in {@code src/main/dashboard}) proxies its calls
 * here.
 */
public final class DashboardDemo {

    static final TopicRef<String> PAYMENT = TopicRef.of("orders.payment", String.class);
    static final TopicRef<String> SHIP = TopicRef.of("orders.ship", String.class);
    static final TopicRef<String> DELIVERED = TopicRef.of("orders.delivered", String.class);
    static final TopicRef<String> NOTIFY = TopicRef.of("customer.notify", String.class);
    static final TopicRef<String> INVOICE = TopicRef.of("billing.invoice", String.class);
    static final TopicRef<String> STOCK = TopicRef.of("stock.adjust", String.class);
    static final TopicRef<String> REPORT = TopicRef.of("reports.nightly", String.class);
    static final WorkflowRef<String, String> ORDER = WorkflowRef.of("order", String.class, String.class);
    static final SignalRef<String> APPROVAL = SignalRef.of("approval", String.class);

    private DashboardDemo() {
    }

    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 8085;
        MemoryFeed<String> carrier = MemoryFeed.partitioned("eu", "us", "apac");
        MemoryFeed<String> inventory = MemoryFeed.of();
        Feeds feeds = Feeds.of(
            Feed.builder("carrier", carrier).into(DELIVERED, entry -> Creation.of(entry, entry)).pollInterval(Duration.ofSeconds(2)).build(),
            Feed.builder("inventory", inventory).into(STOCK, entry -> Creation.of(entry, entry)).build());
        Flows flows = Flows.of(Flows.register(ORDER, (flow, order) -> {
            String hold = flow.uuid().toString();
            String reservation = flow.step("reserve", () -> "{\"order\":\"" + order + "\",\"reservation\":\"" + hold + "\"}");
            flow.onFailure("release", () -> "released " + reservation);
            flow.sleep(Duration.ofSeconds(ThreadLocalRandom.current().nextInt(5, 90)));
            if (order.endsWith("6")) {
                flow.await(APPROVAL, Duration.ofMinutes(15)).orElseThrow(() -> new IllegalStateException("Nobody approved " + order));
            }
            String charged = flow.call("charge", key -> {
                if (order.endsWith("12")) {
                    throw new IllegalStateException("Card declined for " + order);
                }
                return "charged " + key;
            });
            return charged;
        }));
        Recurring recurring = Recurring.of(Schedule.of(REPORT, "hourly-report", Cron.parse("0 * * * *"), "report"));

        TaskEngine engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .node("demo-node")
            .extension(feeds, flows, recurring, new OutcomeRollup(), new CircuitBreaker())
            .configure("OrderTasks", tasks -> tasks
                .eachTask(PAYMENT, task -> {
                    pause(40, 400);
                    if (ThreadLocalRandom.current().nextInt(100) < 12) {
                        throw new IllegalStateException("Payment gateway answered 503 for " + task.identifier());
                    }
                }, options -> options.concurrency(4).retry(Retry.exponential(Duration.ofSeconds(2), Duration.ofSeconds(20)).attempts(4)))
                .eachTask(SHIP, task -> pause(100, 800), options -> options.concurrency(2))
                .eachTask(DELIVERED, task -> pause(10, 60)))
            .configure("CustomerTasks", tasks -> tasks
                .eachTask(NOTIFY, task -> pause(5, 40)))
            .configure("BillingTasks", tasks -> tasks
                .eachTask(INVOICE, task -> {
                    if (task.identifier().hashCode() % 5 == 0) {
                        throw new IllegalArgumentException("Invoice " + task.identifier() + " has no billing address");
                    }
                }, options -> options.retry(Retry.exponential(Duration.ofSeconds(1), Duration.ofSeconds(4)).attempts(2)))
                .eachTask(STOCK, task -> pause(5, 30))
                .eachTask(REPORT, task -> pause(200, 400)))
            .build()
            .start();

        TaskHttpServer server = TaskHttpServer.builder(engine).bind("127.0.0.1", port).showValues(true).build().start();
        System.out.println("Dashboard at http://127.0.0.1:" + server.port() + "/pgtasks/");

        AtomicLong orders = new AtomicLong(1000);
        ScheduledExecutorService load = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().factory());
        load.scheduleAtFixedRate(() -> {
            try {
                long order = orders.incrementAndGet();
                String id = "order-" + order;
                engine.tasks().independently().push(PAYMENT, Insertion.APPEND,
                    Creation.of(id, "{\"order\":\"" + id + "\",\"amount\":" + (order % 97) * 10 + "}").withReference("checkout-" + order)
                        .withHeader("tenant", order % 2 == 0 ? "north" : "south"));
                engine.tasks().independently().push(SHIP, Insertion.APPEND, Creation.of(id, "{\"order\":\"" + id + "\"}").withReference("checkout-" + order));
                engine.tasks().independently().push(NOTIFY, Insertion.APPEND, Creation.of("customer-" + order % 40, "order " + id + " placed"));
                if (order % 3 == 0) {
                    engine.tasks().independently().push(INVOICE, Insertion.APPEND, Creation.of("invoice-" + order, "{\"order\":\"" + id + "\"}"));
                }
                carrier.appendTo(List.of("eu", "us", "apac").get((int) (order % 3)), List.of("delivered-" + id));
                if (order % 2 == 0) {
                    inventory.append("sku-" + order % 13 + ":-1");
                }
                if (order % 4 == 0) {
                    flows.independently().start(ORDER, id, id);
                }
            } catch (RuntimeException e) {
                e.printStackTrace();
            }
        }, 0, 700, TimeUnit.MILLISECONDS);

        // Work that waits: delayed, and suspended until released.
        for (int i = 0; i < 6; i++) {
            engine.tasks().independently().push(REPORT, Insertion.APPEND, Creation.of("report-" + i, "{\"day\":" + i + "}").withDelay(Duration.ofHours(i + 1)));
        }
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            load.shutdownNow();
            server.close();
            engine.close();
        }));
        Thread.currentThread().join();
    }

    private static void pause(int from, int to) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextInt(from, to));
    }
}
