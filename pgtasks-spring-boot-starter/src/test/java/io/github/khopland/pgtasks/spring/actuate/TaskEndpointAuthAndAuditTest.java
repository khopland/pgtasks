package io.github.khopland.pgtasks.spring.actuate;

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
import java.util.concurrent.atomic.AtomicBoolean;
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
import io.github.khopland.pgtasks.spring.dashboard.ParkedTopics;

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
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.test.annotation.DirtiesContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code management.endpoint.tasks.write-roles} and {@link TaskAuditListener} over HTTP on
 * {@code /actuator/tasks}.
 */
@SpringBootTest(classes = TaskEndpointAuthAndAuditTest.App.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "pgtasks.store=memory",
    "management.endpoints.web.exposure.include=health,tasks",
    "management.endpoint.tasks.show-values=when-authorized",
    "management.endpoint.tasks.roles=OPS_VALUES",
    "management.endpoint.tasks.write-roles=OPS_WRITE"
})
@DirtiesContext
class TaskEndpointAuthAndAuditTest {

    static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    static final TopicRef<String> DELETABLE = TopicRef.of("deletable", String.class);
    static final TopicRef<String> PARKED = TopicRef.of("parked", String.class);

    @SpringBootApplication(excludeName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration")
    static class App {

        final List<TaskAuditEvent> events = new CopyOnWriteArrayList<>();
        final AtomicBoolean failFirstListener = new AtomicBoolean(false);

        @Bean
        TaskConfigurer workTasks() {
            return tasks -> tasks.topic(WORK, batch -> batch.decide(task ->
                task.payload().startsWith("fail") ? Decision.failed("secret-error-12345") : Decision.success()),
                topic -> topic.retry(Retry.none()));
        }

        @Bean
        TaskConfigurer deletableTasks() {
            return tasks -> tasks.eachTask(DELETABLE, task -> { });
        }

        @Bean
        TaskConfigurer parkedTasks() {
            return tasks -> tasks.eachTask(PARKED, task -> { });
        }

        @Bean
        ParkedTopics parking() {
            return new ParkedTopics();
        }

        @Bean
        @Order(1)
        TaskAuditListener flakyListener() {
            return event -> {
                if (failFirstListener.get()) {
                    throw new IllegalStateException("audit sink unavailable");
                }
            };
        }

        @Bean
        @Order(2)
        TaskAuditListener recordingListener() {
            return events::add;
        }

        /** Populates servlet principal and roles from test headers, as an auth filter or container would. */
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

    private String base;

    @BeforeEach
    void setUp() {
        base = "http://localhost:" + environment.getProperty("local.server.port") + "/actuator";
        app.events.clear();
        app.failFirstListener.set(false);
    }

    private Response send(String method, String path, String body, String user, String roles) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(10));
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
    @DisplayName("Read-only and unauthenticated callers can read, see canMutate=false, and get 403 with audit events on every mutation")
    void read_only_callers_cannot_mutate_and_are_audited() throws Exception {
        long deadId = tasks.independently().push(WORK, Insertion.APPEND,
            Creation.of("ro-dead", "fail-sensitive-payload").withHeader("secret-header", "top-secret")).id();
        EngineFixture.await("dead-lettered", Duration.ofSeconds(5),
            () -> engine.admin().deadLetters("work", 0, 100).stream().anyMatch(each -> each.id() == deadId));

        // Read-only user reads successfully; values stay masked without OPS_VALUES.
        Response overview = send("GET", "/tasks", null, "alice", "OPS_READ");
        assertThat(overview.status()).isEqualTo(200);
        assertThat(overview.body().path("canMutate").asBoolean()).isFalse();
        assertThat(send("GET", "/tasks/topics/work", null, "alice", "OPS_READ").status()).isEqualTo(200);
        assertThat(send("GET", "/tasks/topics/work/dead-letters", null, "alice", "OPS_READ").status()).isEqualTo(200);
        assertThat(send("GET", "/tasks/topics/work/tasks", null, "alice", "OPS_READ").status()).isEqualTo(200);
        Response task = send("GET", "/tasks/tasks/" + deadId, null, "alice", "OPS_READ");
        assertThat(task.status()).isEqualTo(200);
        assertThat(task.body().path("payload").asString()).isEqualTo("******");
        assertThat(send("GET", "/tasks/extensions/parking", null, "alice", "OPS_READ").status()).isEqualTo(200);
        assertThat(app.events).as("allowed reads produce no audit events").isEmpty();

        // User with OPS_VALUES sees payloads and error messages, still cannot mutate.
        Response withValues = send("GET", "/tasks/tasks/" + deadId, null, "auditor", "OPS_VALUES");
        assertThat(withValues.status()).isEqualTo(200);
        assertThat(withValues.body().path("payload").asString()).isEqualTo("fail-sensitive-payload");

        // Every mutating POST and DELETE is rejected with 403 for read-only user.
        List<String[]> deniedMutations = List.of(
            new String[] {"POST", "/tasks/topics/work/revive", "{\"ids\": \"" + deadId + "\"}", "MUTATE_TASKS", "revive"},
            new String[] {"POST", "/tasks/topics/work/discard", "{\"ids\": \"" + deadId + "\"}", "MUTATE_TASKS", "discard"},
            new String[] {"POST", "/tasks/topics/work/release", "{\"all\": \"true\"}", "MUTATE_TASKS", "release"},
            new String[] {"POST", "/tasks/topics/work/run-now", "{\"all\": \"true\"}", "MUTATE_TASKS", "run-now"},
            new String[] {"POST", "/tasks/topics/work/cancel", "{\"ids\": \"" + deadId + "\"}", "MUTATE_TASKS", "cancel"},
            new String[] {"POST", "/tasks/topics/work/pause", "{}", "MUTATE_TOPIC", "pause"},
            new String[] {"POST", "/tasks/topics/work/resume", "{}", "MUTATE_TOPIC", "resume"},
            new String[] {"POST", "/tasks/topics/work/purge", "{\"outcome\": \"succeeded\", \"before\": \"2000-01-01T00:00:00Z\"}", "MUTATE_TOPIC", "purge"},
            new String[] {"DELETE", "/tasks/topics/deletable", null, "MUTATE_TOPIC", "delete"},
            new String[] {"POST", "/tasks/extensions/parking/park", "{\"topic\": \"parked\"}", "MUTATE_EXTENSION", "park"},
            new String[] {"POST", "/tasks/tasks/" + deadId + "/revive-with-payload", "{\"payload\": \"ok\"}", "MUTATE_TASKS", "revive-with-payload"},
            new String[] {"POST", "/tasks/tasks/" + deadId + "/replay", "{}", "MUTATE_TASKS", "replay"}
        );
        for (String[] each : deniedMutations) {
            app.events.clear();
            Response response = send(each[0], each[1], each[2], "alice", "OPS_READ");
            assertThat(response.status()).as(each[0] + " " + each[1]).isEqualTo(403);
            assertThat(response.body().path("error").asString()).isEqualTo("Forbidden");
            assertThat(app.events).hasSize(1);
            TaskAuditEvent event = app.events.getFirst();
            assertThat(event.actor()).isEqualTo("alice");
            assertThat(event.operation()).isEqualTo(TaskOperation.valueOf(each[3]));
            assertThat(event.action()).isEqualTo(each[4]);
            assertThat(event.allowed()).isFalse();
            assertThat(event.outcome()).isEqualTo("forbidden");
            assertThat(event.timestamp()).isNotNull();
        }

        // Unauthenticated caller is also denied with actor=null.
        app.events.clear();
        Response anonymous = send("POST", "/tasks/topics/work/pause", "{}", null, null);
        assertThat(anonymous.status()).isEqualTo(403);
        assertThat(app.events).hasSize(1);
        assertThat(app.events.getFirst().actor()).isNull();
        assertThat(app.events.getFirst().allowed()).isFalse();
    }

    @Test
    @DisplayName("An operator who may write and see values edits a dead letter's payload, replays a task and searches every topic")
    void edit_and_revive_replay_and_search_over_actuator() throws Exception {
        long deadId = tasks.independently().push(WORK, Insertion.APPEND,
            Creation.of("recover-1", "fail-bad-field").withReference("req-recover")).id();
        EngineFixture.await("dead-lettered", Duration.ofSeconds(5),
            () -> engine.admin().deadLetters("work", 0, 100).stream().anyMatch(each -> each.id() == deadId));

        Response blind = send("POST", "/tasks/tasks/" + deadId + "/revive-with-payload", "{\"payload\": \"fixed\"}", "bob", "OPS_WRITE");
        assertThat(blind.status()).as("may write, but not see payloads").isEqualTo(403);
        Response edited = send("POST", "/tasks/tasks/" + deadId + "/revive-with-payload", "{\"payload\": \"fixed\"}", "carol",
            "OPS_WRITE,OPS_VALUES");
        assertThat(edited.status()).isEqualTo(200);
        assertThat(edited.body().path("revived").asBoolean()).isTrue();
        EngineFixture.await("succeeded with the edited payload", Duration.ofSeconds(5),
            () -> engine.admin().find(deadId).orElseThrow().state().equals("succeeded"));
        assertThat(engine.admin().find(deadId).orElseThrow().payload()).isEqualTo("fixed");

        Response replayed = send("POST", "/tasks/tasks/" + deadId + "/replay", "{}", "bob", "OPS_WRITE");
        assertThat(replayed.status()).isEqualTo(200);
        long copy = replayed.body().path("replayed").asLong();
        assertThat(engine.admin().find(copy).orElseThrow().parentId()).isEqualTo(deadId);

        Response found = send("GET", "/tasks/tasks?reference=req-recover", null, "alice", "OPS_READ");
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.body().path("tasks").findValuesAsString("id")).containsExactly(String.valueOf(copy), String.valueOf(deadId));
        assertThat(found.body().path("tasks").get(0).path("payload").asString()).isEqualTo("******");
        assertThat(send("GET", "/tasks/tasks", null, "alice", "OPS_READ").status()).isEqualTo(400);

        assertThat(app.events).extracting(TaskAuditEvent::action).containsExactly("revive-with-payload", "revive-with-payload", "replay");
        assertThat(app.events).extracting(TaskAuditEvent::allowed).containsExactly(false, true, true);
        assertThat(app.events.get(1).parameters()).containsEntry("payloadEdited", true).containsKey("payloadSha256");
        assertThat(app.events.toString()).doesNotContain("fail-bad-field").doesNotContain("fixed");
    }

    @Test
    @DisplayName("Users with a write role can perform every mutation, and audit events capture outcome without failing when a listener throws")
    void write_role_allows_mutations_and_records_audit_events() throws Exception {
        Response overview = send("GET", "/tasks", null, "bob", "OPS_WRITE");
        assertThat(overview.status()).isEqualTo(200);
        assertThat(overview.body().path("canMutate").asBoolean()).isTrue();

        long deadId = tasks.independently().push(WORK, Insertion.APPEND,
            Creation.of("wr-dead", "fail-secret-payload").withHeader("ssn", "999-99-9999")).id();
        long suspendedId = tasks.independently().push(WORK, Insertion.APPEND, Creation.of("wr-susp", "ok").asSuspended()).id();
        long delayedId = tasks.independently().push(WORK, Insertion.APPEND, Creation.of("wr-delay", "ok").withDelay(Duration.ofHours(1))).id();
        long cancelId = tasks.independently().push(WORK, Insertion.APPEND, Creation.of("wr-cancel", "ok").withDelay(Duration.ofHours(1))).id();
        EngineFixture.await("dead-lettered", Duration.ofSeconds(5),
            () -> engine.admin().deadLetters("work", 0, 100).stream().anyMatch(each -> each.id() == deadId));

        // Enable the throwing audit listener: every action must still succeed and reach the second listener.
        app.failFirstListener.set(true);

        assertThat(send("POST", "/tasks/topics/work/pause", "{}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/topics/work/resume", "{}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/topics/work/release", "{\"ids\": \"" + suspendedId + "\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/topics/work/run-now", "{\"ids\": \"" + delayedId + "\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/topics/work/cancel", "{\"ids\": \"" + cancelId + "\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/topics/work/revive", "{\"ids\": \"" + deadId + "\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        EngineFixture.await("re-dead-lettered", Duration.ofSeconds(5),
            () -> engine.admin().deadLetters("work", 0, 100).stream().anyMatch(each -> each.id() == deadId));
        assertThat(send("POST", "/tasks/topics/work/discard", "{\"ids\": \"" + deadId + "\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/topics/work/purge", "{\"outcome\": \"succeeded\", \"before\": \"2000-01-01T00:00:00Z\"}", "bob", "OPS_WRITE").status())
            .isEqualTo(200);

        // Extension actions on topic and row key, plus a 409 failure.
        assertThat(send("POST", "/tasks/extensions/parking/park", "{\"topic\": \"parked\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);
        assertThat(send("POST", "/tasks/extensions/parking/break", "{\"topic\": \"parked\"}", "bob", "OPS_WRITE").status()).isEqualTo(409);
        assertThat(send("POST", "/tasks/extensions/parking/unpark", "{\"key\": \"parked\"}", "bob", "OPS_WRITE").status()).isEqualTo(200);

        // Delete topic.
        assertThat(send("DELETE", "/tasks/topics/deletable", null, "bob", "OPS_WRITE").status()).isEqualTo(200);

        assertThat(app.events).extracting(TaskAuditEvent::actor).containsOnly("bob");
        assertThat(app.events).extracting(TaskAuditEvent::allowed).containsOnly(true);
        assertThat(app.events).extracting(TaskAuditEvent::action).containsExactly(
            "pause", "resume", "release", "run-now", "cancel", "revive", "discard", "purge", "park", "break", "unpark", "delete");
        assertThat(app.events).extracting(TaskAuditEvent::operation).containsExactly(
            TaskOperation.MUTATE_TOPIC, TaskOperation.MUTATE_TOPIC, TaskOperation.MUTATE_TASKS, TaskOperation.MUTATE_TASKS,
            TaskOperation.MUTATE_TASKS, TaskOperation.MUTATE_TASKS, TaskOperation.MUTATE_TASKS, TaskOperation.MUTATE_TOPIC,
            TaskOperation.MUTATE_EXTENSION, TaskOperation.MUTATE_EXTENSION, TaskOperation.MUTATE_EXTENSION, TaskOperation.MUTATE_TOPIC);

        // Audit records never include raw payloads or sensitive headers.
        String rendered = app.events.toString();
        assertThat(rendered).doesNotContain("fail-secret-payload").doesNotContain("999-99-9999");

        // Extension key action carries view and key in parameters.
        TaskAuditEvent unpark = app.events.stream().filter(each -> each.action().equals("unpark")).findFirst().orElseThrow();
        assertThat(unpark.topic()).isNull();
        assertThat(unpark.parameters()).containsEntry("view", "parking").containsEntry("key", "parked");
        assertThat(unpark.outcome()).isNotNull();

        // Delete carries deletedTasks outcome.
        TaskAuditEvent delete = app.events.getLast();
        assertThat(delete.topic()).isEqualTo("deletable");
        assertThat(delete.outcome().toString()).contains("deletedTasks=0");
    }
}
