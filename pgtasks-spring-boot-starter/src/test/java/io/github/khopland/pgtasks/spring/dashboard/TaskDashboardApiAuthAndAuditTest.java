package io.github.khopland.pgtasks.spring.dashboard;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.Principal;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.Tasks;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.EngineFixture;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskConfigurer;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.http.TaskAuditEvent;
import io.github.khopland.pgtasks.http.TaskAuditListener;
import io.github.khopland.pgtasks.http.TaskOperation;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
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

/**
 * {@code management.endpoint.tasks.write-roles} and {@link TaskAuditListener} on the dashboard's
 * own API ({@code pgtasks.dashboard.api=dashboard}), even when the Actuator {@code tasks} endpoint
 * is not exposed.
 */
@SpringBootTest(classes = TaskDashboardApiAuthAndAuditTest.App.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "pgtasks.store=memory",
    "pgtasks.dashboard.enabled=true",
    "pgtasks.dashboard.path=/admin/pgtasks",
    "pgtasks.dashboard.api=dashboard",
    "management.server.port=0",
    "management.endpoints.web.exposure.include=health",
    "management.endpoint.tasks.write-roles=OPS_WRITE"
})
@DirtiesContext
class TaskDashboardApiAuthAndAuditTest {

    static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    static final TopicRef<String> SCRATCH = TopicRef.of("scratch", String.class);

    @SpringBootApplication(excludeName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration")
    static class App {

        final List<TaskAuditEvent> events = new CopyOnWriteArrayList<>();

        @Bean
        TaskConfigurer workTasks() {
            return tasks -> tasks.topic(WORK, batch -> batch.decide(task -> Decision.success()), topic -> topic.retry(Retry.none()));
        }

        @Bean
        TaskConfigurer scratchTasks() {
            return tasks -> tasks.eachTask(SCRATCH, task -> { });
        }

        @Bean
        ParkedTopics parking() {
            return new ParkedTopics();
        }

        @Bean
        TaskAuditListener recordingListener() {
            return events::add;
        }

        @Bean
        Filter testPrincipalFilter() {
            return new Filter() {
                @Override
                public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {
                    HttpServletRequest http = (HttpServletRequest) request;
                    String user = http.getHeader("X-Test-User");
                    if (user == null || user.isBlank()) {
                        chain.doFilter(request, response);
                        return;
                    }
                    String roleHeader = http.getHeader("X-Test-Roles");
                    Set<String> roles = roleHeader == null || roleHeader.isBlank() ? Set.of()
                        : Arrays.stream(roleHeader.split(",")).map(String::strip).filter(r -> !r.isEmpty()).collect(Collectors.toSet());
                    Principal principal = () -> user;
                    chain.doFilter(new HttpServletRequestWrapper(http) {
                        @Override
                        public Principal getUserPrincipal() {
                            return principal;
                        }

                        @Override
                        public boolean isUserInRole(String role) {
                            return roles.contains(role);
                        }
                    }, response);
                }
            };
        }
    }

    record Response(int status, JsonNode body) {
    }

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Autowired
    Environment environment;
    @Autowired
    Tasks tasks;
    @Autowired
    TaskEngine engine;
    @Autowired
    App app;

    private String server;

    @BeforeEach
    void setUp() {
        server = "http://localhost:" + environment.getProperty("local.server.port");
        app.events.clear();
    }

    private Response send(String method, String path, String body, String user, String roles) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(server + path)).timeout(Duration.ofSeconds(10));
        if (user != null) {
            request.header("X-Test-User", user);
        }
        if (roles != null) {
            request.header("X-Test-Roles", roles);
        }
        if (body != null) {
            request.header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            request.method(method, HttpRequest.BodyPublishers.noBody());
        }
        HttpResponse<String> response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        return new Response(response.statusCode(), response.body().isEmpty() ? null : json.readTree(response.body()));
    }

    @Test
    @DisplayName("Dashboard API replays and searches tasks, and refuses payload edits while values are hidden")
    void dashboard_api_replays_searches_and_refuses_blind_payload_edits() throws Exception {
        long done = tasks.independently().push(WORK, Insertion.APPEND, Creation.of("r-1", "ok").withReference("req-dash")).id();
        EngineFixture.await("succeeded", Duration.ofSeconds(5), () -> engine.admin().find(done).orElseThrow().finished());

        assertThat(send("POST", "/admin/pgtasks/api/tasks/" + done + "/replay", "{}", "alice", "OPS_READ").status()).isEqualTo(403);
        Response replayed = send("POST", "/admin/pgtasks/api/tasks/" + done + "/replay", "{}", "bob", "OPS_WRITE");
        assertThat(replayed.status()).isEqualTo(200);
        long copy = replayed.body().path("replayed").asLong();
        assertThat(send("POST", "/admin/pgtasks/api/tasks/" + done + "/revive-with-payload", "{\"payload\": \"x\"}", "bob", "OPS_WRITE")
            .status()).as("values are hidden from everyone here").isEqualTo(403);

        Response found = send("GET", "/admin/pgtasks/api/tasks?reference=req-dash", null, "alice", "OPS_READ");
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.body().path("tasks").findValuesAsString("id")).containsExactly(String.valueOf(copy), String.valueOf(done));

        assertThat(app.events).extracting(TaskAuditEvent::action).containsExactly("replay", "replay", "revive-with-payload");
        assertThat(app.events).extracting(TaskAuditEvent::allowed).containsExactly(false, true, false);
        assertThat(app.events).extracting(TaskAuditEvent::operation).containsOnly(TaskOperation.MUTATE_TASKS);
    }

    @Test
    @DisplayName("Dashboard API enforces write-roles on POST and DELETE and audits both allowed and denied actions")
    void dashboard_api_enforces_write_roles_and_audits() throws Exception {
        long delayedId = tasks.independently().push(WORK, Insertion.APPEND, Creation.of("d-1", "ok").withDelay(Duration.ofHours(1))).id();

        Response roOverview = send("GET", "/admin/pgtasks/api", null, "alice", "OPS_READ");
        assertThat(roOverview.status()).isEqualTo(200);
        assertThat(roOverview.body().path("canMutate").asBoolean()).isFalse();

        // Read-only user is blocked from POST and DELETE on /admin/pgtasks/api.
        assertThat(send("POST", "/admin/pgtasks/api/topics/work/pause", "{}", "alice", "OPS_READ").status()).isEqualTo(403);
        assertThat(send("POST", "/admin/pgtasks/api/topics/work/cancel", "{\"ids\": \"" + delayedId + "\"}", "alice", "OPS_READ").status()).isEqualTo(403);
        assertThat(send("POST", "/admin/pgtasks/api/extensions/parking/park", "{\"topic\": \"work\"}", "alice", "OPS_READ").status()).isEqualTo(403);
        assertThat(send("DELETE", "/admin/pgtasks/api/topics/scratch", null, "alice", "OPS_READ").status()).isEqualTo(403);

        assertThat(app.events).hasSize(4);
        assertThat(app.events).extracting(TaskAuditEvent::actor).containsOnly("alice");
        assertThat(app.events).extracting(TaskAuditEvent::allowed).containsOnly(false);

        app.events.clear();

        // Write user succeeds on overview, POST, extension action, and DELETE, and every mutation is audited.
        Response rwOverview = send("GET", "/admin/pgtasks/api", null, "bob", "OPS_WRITE");
        assertThat(rwOverview.status()).isEqualTo(200);
        assertThat(rwOverview.body().path("canMutate").asBoolean()).isTrue();

        assertThat(send("POST", "/admin/pgtasks/api/topics/work/pause", "{}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/admin/pgtasks/api/topics/work/resume", "{}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/admin/pgtasks/api/topics/work/cancel", "{\"ids\": \"" + delayedId + "\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/admin/pgtasks/api/extensions/parking/park", "{\"topic\": \"work\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/admin/pgtasks/api/extensions/parking/unpark", "{\"key\": \"work\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("DELETE", "/admin/pgtasks/api/topics/scratch", null, "bob", "OPS_WRITE").status()).isEqualTo(200);

        assertThat(app.events).extracting(TaskAuditEvent::actor).containsOnly("bob");
        assertThat(app.events).extracting(TaskAuditEvent::allowed).containsOnly(true);
        assertThat(app.events).extracting(TaskAuditEvent::action).containsExactly("pause", "resume", "cancel", "park", "unpark", "delete");
        assertThat(app.events).extracting(TaskAuditEvent::operation).containsExactly(
            TaskOperation.MUTATE_TOPIC, TaskOperation.MUTATE_TOPIC, TaskOperation.MUTATE_TASKS,
            TaskOperation.MUTATE_EXTENSION, TaskOperation.MUTATE_EXTENSION, TaskOperation.MUTATE_TOPIC);
    }
}
