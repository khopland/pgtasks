package io.github.khopland.pgtasks.spring.actuate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Ordering;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.EffectiveSettings;
import io.github.khopland.pgtasks.engine.EngineFixture;
import io.github.khopland.pgtasks.engine.TaskConfigurer;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.feed.Feed;
import io.github.khopland.pgtasks.feed.Feeds;
import io.github.khopland.pgtasks.feed.PartitionStatus;
import io.github.khopland.pgtasks.feed.test.MemoryFeed;
import io.github.khopland.pgtasks.micrometer.FeedMetrics;
import io.micrometer.core.instrument.MeterRegistry;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** A Boot app that reads a feed: its settings from properties, its health and gauges, and its view and actions over HTTP. */
@SpringBootTest(classes = FeedsEndpointTest.App.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "pgtasks.store=memory",
    "pgtasks.topics.feed.orders.feed.page-size=2",
    "pgtasks.topics.feed.orders.feed.poll-interval=50ms",
    "pgtasks.extensions.feeds.keeper-interval=30s",
    "management.endpoints.web.exposure.include=health,tasks",
    "management.endpoint.health.show-details=always",
    "management.endpoint.tasks.show-values=always"
})
@DirtiesContext
class FeedsEndpointTest {

    static final TopicRef<String> EVENTS = TopicRef.of("events", String.class);

    @SpringBootApplication(excludeName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration")
    static class App {
        final List<String> handled = new CopyOnWriteArrayList<>();

        @Bean
        MemoryFeed<String> orders() {
            return MemoryFeed.<String>of().append(List.of("a", "b", "c"));
        }

        /** Every entry has the identifier "orders", so they run one at a time, in the order they were read. */
        @Bean
        TaskConfigurer events() {
            return tasks -> tasks.eachTask(EVENTS, task -> handled.add(task.payload()),
                options -> options.ordering(Ordering.SINGULAR_BY_IDENTIFIER));
        }

        /** Every second unless the properties say otherwise. */
        @Bean
        Feeds feeds(MemoryFeed<String> orders) {
            return Feeds.of(Feed.builder("orders", orders).into(EVENTS, entry -> Creation.of("orders", entry))
                .pollInterval(Duration.ofSeconds(1)).build());
        }
    }

    record Response(int status, JsonNode body) {
    }

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Autowired
    Environment environment;
    @Autowired
    TaskEngine engine;
    @Autowired
    Feeds feeds;
    @Autowired
    App app;
    @Autowired
    MemoryFeed<String> orders;
    @Autowired
    MeterRegistry meters;

    private String base;

    @BeforeEach
    void base() throws InterruptedException {
        base = "http://localhost:" + environment.getProperty("local.server.port") + "/actuator";
        EngineFixture.await("the feed to be read", Duration.ofSeconds(10), () -> app.handled.size() >= 3);
    }

    private Response send(String method, String path, String body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(10));
        if (body != null) {
            request.header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body().isEmpty() ? null : json.readTree(response.body()));
    }

    private PartitionStatus status() {
        return feeds.status("orders").getFirst();
    }

    @Test
    void properties_set_the_feeds_settings() {
        EffectiveSettings topic = engine.effectiveSettings().stream().filter(each -> each.topic().equals("feed.orders")).findFirst().orElseThrow();
        assertThat(topic.settings().get("feed.page-size")).isEqualTo(new EffectiveSettings.Setting("2", EffectiveSettings.Source.OVERRIDE));
        assertThat(topic.settings().get("feed.poll-interval")).isEqualTo(new EffectiveSettings.Setting("PT0.05S", EffectiveSettings.Source.OVERRIDE));
        assertThat(engine.engineSettings().get("feeds.keeper-interval").source()).isEqualTo(EffectiveSettings.Source.OVERRIDE);
    }

    @Test
    void the_feeds_view_and_its_actions_over_http() throws Exception {
        JsonNode row = send("GET", "/tasks/extensions/feeds", null).body().path("rows").get(0);
        assertThat(row.path("key").asString()).isEqualTo("orders/0");
        assertThat(row.path("values").path("cursor").asString()).isEqualTo("3");
        assertThat(row.path("values").path("lag").asLong()).isZero();
        assertThat(row.path("actions").valueStream().map(JsonNode::asString).toList()).contains("pause", "read-now", "seek", "latest");
        assertThat(row.path("values").path("topic").asString()).isEqualTo("feed.orders");
        assertThat(row.path("values").path("source").asString()).isEqualTo("In memory");
        assertThat(row.path("values").path("source-type").asString()).isEqualTo("MemoryFeed");
        assertThat(row.path("values").path("into").valueStream().map(JsonNode::asString).toList()).containsExactly("events");

        assertThat(send("POST", "/tasks/extensions/feeds/pause", "{\"key\": \"orders/0\"}").status()).isEqualTo(200);
        assertThat(status().paused()).isTrue();
        orders.append("d");
        EngineFixture.await("the lag to show while paused", Duration.ofSeconds(5), () -> status().lag() == 1L);

        // An Actuator body holds only strings: the parameters are a JSON object written as one.
        Response sought = send("POST", "/tasks/extensions/feeds/seek", "{\"key\": \"orders/0\", \"params\": \"{\\\"cursor\\\": \\\"1\\\"}\"}");
        assertThat(sought.status()).as("%s", sought.body()).isEqualTo(200);
        assertThat(send("POST", "/tasks/extensions/feeds/resume", "{\"key\": \"orders/0\"}").status()).isEqualTo(200);
        EngineFixture.await("b, c and d to be read (again)", Duration.ofSeconds(10),
            () -> app.handled.size() == 6 && status().lag() == 0L);
        assertThat(app.handled).containsExactly("a", "b", "c", "b", "c", "d");
        assertThat(send("POST", "/tasks/extensions/feeds/seek", "{\"key\": \"orders/0\"}").status())
            .as("a seek needs a cursor").isEqualTo(400);
        assertThat(send("POST", "/tasks/extensions/feeds/seek", "{\"key\": \"orders/0\", \"params\": \"cursor=1\"}").body().path("error").asString())
            .contains("params must be a JSON object");
    }

    /** The topic a feed reads through is the feeds extension's, so the dashboard can tell it from the app's own. */
    @Test
    void the_feed_topic_is_owned_by_the_feeds() throws Exception {
        Map<String, JsonNode> topics = new HashMap<>();
        send("GET", "/tasks", null).body().path("topics").forEach(topic -> topics.put(topic.path("name").asString(), topic));

        assertThat(topics.get("feed.orders").path("owner").asString()).isEqualTo("feeds");
        assertThat(topics.get("events").hasNonNull("owner")).as("the app's own topic").isFalse();
    }

    @Test
    void the_feeds_have_a_health_and_gauges() throws Exception {
        JsonNode health = send("GET", "/health", null).body().path("components").path("feeds");
        assertThat(health.path("status").asString()).isEqualTo("UP");
        assertThat(health.path("details").path("partitions").asInt()).isOne();
        assertThat(health.path("details").path("failingPartitions").asInt()).isZero();

        assertThat(meters.get(FeedMetrics.PARTITIONS).gauge().value()).isOne();
        assertThat(meters.get(FeedMetrics.FAILURES).tag("feed", "orders").tag("partition", "0").gauge().value()).isZero();
        assertThat(meters.get(FeedMetrics.LAG).tag("feed", "orders").gauge()).isNotNull();
    }
}
