package com.example.orders;

import java.net.CookieManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.khopland.pgtasks.flow.Flows;
import io.github.khopland.pgtasks.flow.RunStatus;
import io.github.khopland.pgtasks.flow.RunView;

import com.example.orders.OrderService.Line;
import com.example.orders.OrderService.PlaceOrder;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.MountableFile;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The profile flow on Postgres, as an operator sees it: an order's run fails when the carrier
 * rejects its shipment, is retried from that step through the tasks endpoint (as the dashboard
 * does), waits for its delivery, and finishes when an operator sends the delivery as a signal.
 */
@Testcontainers
@ActiveProfiles("flow")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "orders.partners.url=http://localhost:1")
class OrderWorkflowPostgresTest {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17")
        .withDatabaseName("orders")
        .withCopyFileToContainer(MountableFile.forHostPath("docker/init.sql"), "/docker-entrypoint-initdb.d/init.sql");

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "orders_app");
        registry.add("spring.datasource.password", () -> "app");
    }

    /** Partners in memory: the carrier rejects shipments while {@code rejectShipments} is set. */
    static final class ScriptedPartners extends Partners {
        volatile boolean rejectShipments;
        final Map<String, AtomicInteger> calls = new ConcurrentHashMap<>();

        ScriptedPartners() {
            super(URI.create("http://unused"), Duration.ofSeconds(1));
        }

        private void count(String what, String idempotencyKey) {
            calls.computeIfAbsent(what + " " + idempotencyKey, key -> new AtomicInteger()).incrementAndGet();
        }

        @Override
        public String pay(String orderId, long amountCents, String idempotencyKey) {
            count("pay", idempotencyKey);
            return "pay-" + orderId;
        }

        @Override
        public String ship(String orderId, String idempotencyKey) throws Rejected {
            count("ship", idempotencyKey);
            if (rejectShipments) {
                throw new Rejected("/shipments rejected " + orderId + ": no such postcode");
            }
            return "TRK-" + orderId;
        }

        @Override
        public String notify(String orderId, String customerId, String kind, String idempotencyKey) {
            count("notify " + kind, idempotencyKey);
            return "sent";
        }
    }

    @TestConfiguration
    static class Fakes {
        @Bean
        @Primary
        ScriptedPartners scriptedPartners() {
            return new ScriptedPartners();
        }
    }

    @Autowired
    OrderService orders;

    @Autowired
    Flows flows;

    @Autowired
    ScriptedPartners partners;

    @Autowired
    JdbcTemplate jdbc;

    @LocalServerPort
    int port;

    private final HttpClient client = HttpClient.newBuilder().cookieHandler(new CookieManager()).build();

    @Test
    void a_rejected_shipment_is_retried_by_an_operator_and_a_delivery_signalled_from_the_endpoint() throws Exception {
        partners.rejectShipments = true;
        String orderId = orders.place(new PlaceOrder("req-1", "c-1", List.of(new Line("sku-1", 2)))).orderId();

        RunView failed = awaitStatus(orderId, RunStatus.FAILED);
        assertThat(failed.error()).contains("Step 'ship' failed after 1 attempt").contains("no such postcode");
        assertThat(jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId)).isEqualTo("PAID");

        partners.rejectShipments = false;
        assertThat(operator("flow-runs/retry", Long.toString(failed.runId()), null).statusCode()).isEqualTo(200);
        RunView waiting = awaitStatus(orderId, RunStatus.WAITING);
        assertThat(waiting.waitingFor()).isEqualTo("signal 'delivered'");
        await("the customer to be told", () -> "COMPLETED".equals(jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId)));

        String delivered = "{\"orderId\":\"" + orderId + "\",\"tracking\":\"TRK-" + orderId + "\",\"at\":\"2026-12-07T10:00:00Z\"}";
        HttpResponse<String> signalled = operator("flow-runs/signal", Long.toString(failed.runId()),
            Map.of("name", "delivered", "payload", delivered));
        assertThat(signalled.statusCode()).as(signalled.body()).isEqualTo(200);

        RunView done = awaitStatus(orderId, RunStatus.COMPLETED);
        assertThat(done.output()).contains("delivered 2026-12-07T10:00:00Z");
        assertThat(flows.journal(done.runId())).extracting(event -> event.kind() + " " + event.name())
            .containsExactly("step reserve", "step charge", "step paid", "step ship", "step shipped", "signal delivered");
        assertThat(partners.calls).as("one payment; the shipment tried twice with one key; the customer told once it shipped")
            .hasSize(3).containsKeys("pay order/" + orderId + "/2", "ship order/" + orderId + "/4")
            .satisfies(calls -> assertThat(calls.get("ship order/" + orderId + "/4")).hasValue(2))
            .satisfies(calls -> assertThat(calls.keySet()).filteredOn(key -> key.startsWith("notify shipped ")).hasSize(1));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM stock_movement WHERE order_id = ?", Integer.class, orderId)).isEqualTo(1);
    }

    private RunView awaitStatus(String orderId, RunStatus status) throws InterruptedException {
        await(orderId + " to be " + status, () -> flows.handle(OrderWorkflow.ORDER, orderId).view().map(run -> run.status() == status)
            .orElse(false));
        return flows.handle(OrderWorkflow.ORDER, orderId).view().orElseThrow();
    }

    private static void await(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("timed out waiting for " + what).isLessThan(deadline);
            Thread.sleep(100);
        }
    }

    /** An action of the endpoint as the dashboard calls it: a session, and the CSRF token from config.json (scripts/ops.sh). */
    private HttpResponse<String> operator(String action, String key, Map<String, String> parameters) throws Exception {
        String auth = "Basic " + Base64.getEncoder().encodeToString("ops:ops".getBytes(StandardCharsets.UTF_8));
        String config = client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/pgtasks/config.json"))
            .header("Authorization", auth).build(), HttpResponse.BodyHandlers.ofString()).body();
        String token = group(config, "\"token\":\"([^\"]+)\"");
        String header = group(config, "\"header\":\"([^\"]+)\"");
        String body = "{\"key\":\"" + key + "\"" + (parameters == null ? "" : ",\"params\":" + quote(json(parameters))) + "}";
        return client.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/actuator/tasks/extensions/" + action))
            .header("Authorization", auth).header(header, token).header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String group(String text, String regex) {
        Matcher matcher = Pattern.compile(regex).matcher(text);
        assertThat(matcher.find()).as("%s in %s", regex, text).isTrue();
        return matcher.group(1);
    }

    private static String json(Map<String, String> values) {
        StringBuilder json = new StringBuilder("{");
        values.forEach((name, value) -> json.append(json.length() > 1 ? "," : "").append(quote(name)).append(':').append(quote(value)));
        return json.append('}').toString();
    }

    private static String quote(String text) {
        return "\"" + text.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
