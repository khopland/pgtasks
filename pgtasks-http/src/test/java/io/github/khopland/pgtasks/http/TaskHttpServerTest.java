package io.github.khopland.pgtasks.http;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.extension.Extension;
import io.github.khopland.pgtasks.engine.extension.OperatorView;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TaskHttpServerTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private final JsonMapper json = JsonMapper.builder().build();

    private record Response(int status, String body, String csp, Map<String, List<String>> headers) {
        String header(String name) {
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (name.equalsIgnoreCase(entry.getKey()) && entry.getValue() != null && !entry.getValue().isEmpty()) {
                    return entry.getValue().getFirst();
                }
            }
            return null;
        }
    }

    private Response send(String method, String url, String body) throws Exception {
        return send(method, url, body, Map.of());
    }

    private Response send(String method, String url, String body, Map<String, String> headers) throws Exception {
        return sendRaw(method, url, body, body == null ? null : "application/json", headers);
    }

    private Response sendRaw(String method, String url, String body, String contentType, Map<String, String> headers) throws Exception {
        HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        if (contentType != null) {
            conn.setRequestProperty("Content-Type", contentType);
        }
        headers.forEach(conn::setRequestProperty);
        if (body != null) {
            conn.setDoOutput(true);
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            conn.getOutputStream().write(bytes);
        }
        int status = conn.getResponseCode();
        InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
        String text = stream == null ? "" : new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, text, conn.getHeaderField("Content-Security-Policy"), conn.getHeaderFields());
    }

    @Test
    void serves_dashboard_assets_operator_api_flow_and_masks_values_by_default() throws Exception {
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> Decision.success())))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine)
                 .bind("127.0.0.1", 0)
                 .basePath("/ops")
                 .build()
                 .start()) {

            String base = "http://127.0.0.1:" + server.port() + "/ops";
            long taskId = engine.tasks().independently().push(WORK, Insertion.APPEND,
                Creation.of("id-1", "secret-payload").withDelay(Duration.ofHours(1)).withHeader("tenant", "north")).id();

            // Dashboard static assets + config.json
            Response index = send("GET", base + "/", null);
            assertThat(index.status()).isEqualTo(200);
            assertThat(index.csp()).contains("script-src 'self'");
            assertThat(index.body()).contains("app.js");

            Response config = send("GET", base + "/config.json", null);
            assertThat(config.status()).isEqualTo(200);
            assertThat(json.readTree(config.body()).path("endpoint").asString()).isEqualTo("/ops/api");

            // Overview + masked task + flow
            JsonNode overview = json.readTree(send("GET", base + "/api", null).body());
            assertThat(overview.path("canMutate").asBoolean()).isTrue();
            assertThat(overview.path("topics").size()).isOne();

            JsonNode task = json.readTree(send("GET", base + "/api/tasks/" + taskId, null).body());
            assertThat(task.path("payload").asString()).isEqualTo(TaskHttpHandler.HIDDEN);
            assertThat(task.path("headers").path("tenant").asString()).isEqualTo(TaskHttpHandler.HIDDEN);

            JsonNode flow = json.readTree(send("GET", base + "/api/tasks/" + taskId + "/flow", null).body());
            assertThat(flow.path("rootId").asLong()).isEqualTo(taskId);
            assertThat(flow.path("tasks").size()).isOne();

            // Mutating action: pause + resume + cancel
            assertThat(send("POST", base + "/api/topics/work/pause", "{}").status()).isEqualTo(200);
            assertThat(send("POST", base + "/api/topics/work/resume", "{}").status()).isEqualTo(200);
            long secondId = engine.tasks().independently().push(WORK, Insertion.APPEND,
                Creation.of("id-2", "second-payload").withDelay(Duration.ofHours(1))).id();
            JsonNode cancelled = json.readTree(send("POST", base + "/api/topics/work/cancel",
                "{\"ids\": \"" + taskId + "," + secondId + "\"}").body());
            assertThat(cancelled.path("cancelled").asInt()).isEqualTo(2);
            assertThat(cancelled.path("cancelling").asInt()).isZero();

            // Finished tasks: newest-first by default, opaque cursor paging, oldest-first option, and validation
            JsonNode page1 = json.readTree(send("GET", base + "/api/topics/work/finished?limit=1", null).body());
            assertThat(page1.path("order").asString()).isEqualTo("newest");
            assertThat(page1.path("tasks").size()).isOne();
            assertThat(page1.path("tasks").get(0).path("id").asLong()).isEqualTo(secondId);
            assertThat(page1.path("tasks").get(0).path("state").asString()).isEqualTo("cancelled");
            assertThat(page1.path("tasks").get(0).path("finished").asBoolean()).isTrue();
            assertThat(page1.path("tasks").get(0).path("payload").asString()).isEqualTo(TaskHttpHandler.HIDDEN);
            String nextCursor = page1.path("next").asString();
            assertThat(nextCursor).isNotBlank();

            JsonNode page2 = json.readTree(send("GET", base + "/api/topics/work/finished?limit=1&cursor=" + nextCursor, null).body());
            assertThat(page2.path("tasks").size()).isOne();
            assertThat(page2.path("tasks").get(0).path("id").asLong()).isEqualTo(taskId);
            assertThat(page2.path("next").isNull()).isTrue();

            JsonNode oldest = json.readTree(send("GET", base + "/api/topics/work/finished?order=oldest&outcome=cancelled&identifier=id-1", null).body());
            assertThat(oldest.path("order").asString()).isEqualTo("oldest");
            assertThat(oldest.path("tasks").size()).isOne();
            assertThat(oldest.path("tasks").get(0).path("id").asLong()).isEqualTo(taskId);
            assertThat(json.readTree(send("GET", base + "/api/topics/work/finished?outcome=succeeded", null).body())
                .path("tasks").size()).isZero();
            assertThat(send("GET", base + "/api/topics/work/finished?outcome=nonsense", null).status()).isEqualTo(400);
            assertThat(send("GET", base + "/api/topics/work/finished?order=sideways", null).status()).isEqualTo(400);
            assertThat(send("GET", base + "/api/topics/work/finished?cursor=not-a-cursor", null).status()).isEqualTo(400);
        }
    }

    @Test
    void lists_and_cancels_one_groups_tasks() throws Exception {
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> Decision.success())))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine).bind("127.0.0.1", 0).build().start()) {

            String base = "http://127.0.0.1:" + server.port() + "/pgtasks";
            engine.tasks().independently().push(WORK, Insertion.APPEND, List.of(
                Creation.of("a-1", "x").withDelay(Duration.ofHours(1)).withGroup("tenant-a"),
                Creation.of("a-2", "x").withDelay(Duration.ofHours(1)).withGroup("tenant-a"),
                Creation.of("b-1", "x").withDelay(Duration.ofHours(1)).withGroup("tenant-b"),
                Creation.of("none", "x").withDelay(Duration.ofHours(1))));

            JsonNode tenantA = json.readTree(send("GET", base + "/api/topics/work/tasks?group=tenant-a", null).body());
            assertThat(tenantA.path("tasks").valueStream().map(task -> task.path("identifier").asString())).containsExactly("a-1", "a-2");
            assertThat(tenantA.path("tasks").get(0).path("group").asString()).isEqualTo("tenant-a");
            long ungrouped = json.readTree(send("GET", base + "/api/topics/work/tasks?identifier=none", null).body())
                .path("tasks").get(0).path("id").asLong();
            assertThat(json.readTree(send("GET", base + "/api/tasks/" + ungrouped, null).body()).path("group").isNull()).isTrue();

            JsonNode cancelled = json.readTree(send("POST", base + "/api/topics/work/cancel", "{\"group\": \"tenant-a\"}").body());
            assertThat(cancelled.path("cancelled").asInt()).isEqualTo(2);
            JsonNode left = json.readTree(send("GET", base + "/api/topics/work/tasks", null).body());
            assertThat(left.path("tasks").valueStream().map(task -> task.path("identifier").asString())).containsExactly("b-1", "none");
            JsonNode finished = json.readTree(send("GET", base + "/api/topics/work/finished?group=tenant-a&order=oldest", null).body());
            assertThat(finished.path("tasks").valueStream().map(task -> task.path("identifier").asString())).containsExactly("a-1", "a-2");
            Response unnamed = send("POST", base + "/api/topics/work/cancel", "{}");
            assertThat(unnamed.status()).isEqualTo(400);
            assertThat(json.readTree(unnamed.body()).path("error").asString()).contains("\"group\"");
        }
    }

    @Test
    void read_only_mode_blocks_mutations_and_sets_can_mutate_false() throws Exception {
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { }))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine)
                 .bind("127.0.0.1", 0)
                 .readOnly(true)
                 .showValues(true)
                 .build()
                 .start()) {

            String base = "http://127.0.0.1:" + server.port() + "/pgtasks";
            JsonNode overview = json.readTree(send("GET", base + "/api", null).body());
            assertThat(overview.path("canMutate").asBoolean()).isFalse();
            assertThat(send("POST", base + "/api/topics/work/pause", "{}").status()).isEqualTo(403);
            assertThat(send("DELETE", base + "/api/topics/work", null).status()).isEqualTo(403);
        }
    }

    @Test
    void parameterized_extension_action_validates_and_forwards_parameters() throws Exception {
        AtomicReference<Map<String, String>> captured = new AtomicReference<>();
        Extension ext = Extension.of("demo", context -> context.operatorView(new OperatorView() {
            @Override
            public String name() {
                return "demo";
            }

            @Override
            public String title() {
                return "Demo";
            }

            @Override
            public List<Column> columns() {
                return List.of(Column.of("topic", "Topic", Column.Kind.TOPIC));
            }

            @Override
            public List<Row> rows() {
                return List.of(Row.of("work", Map.of("topic", "work"), "tune"));
            }

            @Override
            public List<Action> actions() {
                return List.of(Action.withParameters("tune", "Tune", null,
                    List.of(
                        Parameter.required("limit", "Limit"),
                        Parameter.optional("mode", "Mode").withOptions(List.of("strict", "sliding"))),
                    (key, params) -> captured.set(Map.copyOf(params))));
            }
        }));

        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .extension(ext)
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { }))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine)
                 .bind("127.0.0.1", 0)
                 .build()
                 .start()) {

            String base = "http://127.0.0.1:" + server.port() + "/pgtasks/api";
            JsonNode view = json.readTree(send("GET", base + "/extensions/demo", null).body());
            assertThat(view.path("actions").get(0).path("parameters").size()).isEqualTo(2);

            assertThat(send("POST", base + "/extensions/demo/tune", "{\"key\":\"work\"}").status()).isEqualTo(400);
            assertThat(send("POST", base + "/extensions/demo/tune",
                "{\"key\":\"work\",\"params\":{\"limit\":\"5\",\"mode\":\"invalid\"}}").status()).isEqualTo(400);
            assertThat(send("POST", base + "/extensions/demo/tune",
                "{\"key\":\"work\",\"params\":{\"limit\":\"5\",\"extra\":\"x\"}}").status()).isEqualTo(400);

            Response ok = send("POST", base + "/extensions/demo/tune",
                "{\"key\":\"work\",\"params\":{\"limit\":\"5\",\"mode\":\"strict\"}}");
            assertThat(ok.status()).isEqualTo(200);
            assertThat(captured.get()).containsEntry("limit", "5").containsEntry("mode", "strict");

            // As the Actuator endpoint passes them: the object written as a string.
            Response text = send("POST", base + "/extensions/demo/tune",
                "{\"key\":\"work\",\"params\":\"{\\\"limit\\\":\\\"7\\\",\\\"mode\\\":\\\"sliding\\\"}\"}");
            assertThat(text.status()).isEqualTo(200);
            assertThat(captured.get()).containsEntry("limit", "7").containsEntry("mode", "sliding");
            assertThat(send("POST", base + "/extensions/demo/tune", "{\"key\":\"work\",\"params\":\"limit=7\"}").status()).isEqualTo(400);
        }
    }

    @Test
    void a_row_opens_in_full_with_its_tables_and_task_data_hidden_unless_values_are_shown() throws Exception {
        List<String> retried = new CopyOnWriteArrayList<>();
        Extension ext = Extension.of("runs", context -> context.operatorView(new OperatorView() {
            @Override
            public String name() {
                return "runs";
            }

            @Override
            public String title() {
                return "Runs";
            }

            @Override
            public List<Column> columns() {
                return List.of(Column.of("status", "Status", Column.Kind.STATUS), Column.of("input", "Input", Column.Kind.CODE).payload());
            }

            @Override
            public List<Row> rows() {
                return List.of(Row.of("a/1", Map.of("status", "waiting", "input", "secret-input"), "retry"));
            }

            @Override
            public boolean hasDetail() {
                return true;
            }

            @Override
            public Optional<Detail> detail(String key) {
                if (!key.equals("a/1") && !key.equals("1")) {
                    return Optional.empty();
                }
                return Optional.of(Detail.of("Run a/1", columns(), Map.of("status", "waiting", "input", "secret-input"), Set.of("retry"))
                    .withTable(Table.of("journal", "Journal", List.of(Column.text("kind", "Kind"), Column.of("task", "Task", Column.Kind.TASK),
                        Column.of("result", "Result", Column.Kind.CODE).payload(), Column.of("hourly", "Per hour", Column.Kind.SERIES)),
                        List.of(Row.of("1", Map.of("kind", "step", "task", 42L, "result", "secret-result", "hourly", List.of(1L, 2L)))))
                        .withNote("What it did")));
            }

            @Override
            public List<Action> actions() {
                return List.of(Action.of("retry", "Retry", null, retried::add));
            }
        }));

        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .extension(ext)
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { }))
                .build()
                .start();
             TaskHttpServer hiding = TaskHttpServer.builder(engine).bind("127.0.0.1", 0).build().start();
             TaskHttpServer showing = TaskHttpServer.builder(engine).bind("127.0.0.1", 0).showValues(true).build().start()) {

            String base = "http://127.0.0.1:" + hiding.port() + "/pgtasks/api";
            JsonNode view = json.readTree(send("GET", base + "/extensions/runs", null).body());
            assertThat(view.path("detail").asBoolean()).isTrue();
            assertThat(view.path("columns").get(0).path("kind").asString()).isEqualTo("status");
            assertThat(view.path("columns").get(1).path("payload").asBoolean()).isTrue();
            assertThat(view.path("rows").get(0).path("values").path("input").asString()).isEqualTo(OperatorApi.HIDDEN);

            Response opened = send("GET", base + "/extensions/runs/row?key=a%2F1", null);
            assertThat(opened.status()).isEqualTo(200);
            JsonNode detail = json.readTree(opened.body());
            assertThat(detail.path("title").asString()).isEqualTo("Run a/1");
            assertThat(detail.path("key").asString()).isEqualTo("a/1");
            assertThat(detail.path("values").path("status").asString()).isEqualTo("waiting");
            assertThat(detail.path("values").path("input").asString()).isEqualTo(OperatorApi.HIDDEN);
            assertThat(detail.path("actions").get(0).asString()).isEqualTo("retry");
            assertThat(detail.path("view").path("actions").get(0).path("name").asString()).isEqualTo("retry");
            JsonNode journal = detail.path("tables").get(0);
            assertThat(journal.path("name").asString()).isEqualTo("journal");
            assertThat(journal.path("note").asString()).isEqualTo("What it did");
            JsonNode event = journal.path("rows").get(0).path("values");
            assertThat(event.path("task").asLong()).isEqualTo(42L);
            assertThat(event.path("result").asString()).isEqualTo(OperatorApi.HIDDEN);
            assertThat(event.path("hourly").valueStream().map(JsonNode::asLong).toList()).containsExactly(1L, 2L);

            String shown = "http://127.0.0.1:" + showing.port() + "/pgtasks/api";
            JsonNode visible = json.readTree(send("GET", shown + "/extensions/runs/row?key=a%2F1", null).body());
            assertThat(visible.path("values").path("input").asString()).isEqualTo("secret-input");
            assertThat(visible.path("tables").get(0).path("rows").get(0).path("values").path("result").asString()).isEqualTo("secret-result");

            assertThat(send("GET", base + "/extensions/runs/row?key=b", null).status()).isEqualTo(404);
            assertThat(send("GET", base + "/extensions/runs/row", null).status()).isEqualTo(400);
            assertThat(send("GET", base + "/extensions/nothing/row?key=a", null).status()).isEqualTo(404);
            assertThat(send("GET", base + "/extensions/runs/other?key=a", null).status()).isEqualTo(404);

            assertThat(send("POST", base + "/extensions/runs/retry", "{\"key\": \"1\"}").status())
                .as("an action on a row the table names otherwise, offered on its page").isEqualTo(200);
            assertThat(send("POST", base + "/extensions/runs/retry", "{\"key\": \"b\"}").status()).isEqualTo(404);
            assertThat(retried).containsExactly("1");
        }
    }

    @Test
    void standalone_server_supports_role_based_authorizer_and_audit_listeners() throws Exception {
        List<TaskAuditEvent> events = new CopyOnWriteArrayList<>();
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { }))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine)
                 .bind("127.0.0.1", 0)
                 .authorizer(OperatorAuthorizer.roles(false, Set.of("OPS_VALUES"), Set.of("OPS_WRITE")))
                 .callerResolver(exchange -> {
                     String user = exchange.getRequestHeaders().getFirst("X-User");
                     if (user == null || user.isBlank()) {
                         return OperatorCaller.ANONYMOUS;
                     }
                     String rawRoles = exchange.getRequestHeaders().getFirst("X-Roles");
                     Set<String> roles = rawRoles == null || rawRoles.isBlank() ? Set.of()
                         : Arrays.stream(rawRoles.split(",")).map(String::strip).filter(r -> !r.isEmpty()).collect(Collectors.toSet());
                     return OperatorCaller.of(user, roles);
                 })
                 .auditListener(events::add)
                 .build()
                 .start()) {

            long taskId = engine.tasks().independently().push(WORK, Insertion.APPEND,
                Creation.of("id-1", "secret-body").withDelay(Duration.ofHours(1))).id();
            String base = "http://127.0.0.1:" + server.port() + "/pgtasks/api";

            // Read-only user sees masked payload, canMutate=false, and is denied mutations (audited).
            Map<String, String> reader = Map.of("X-User", "alice", "X-Roles", "OPS_READ");
            JsonNode overview = json.readTree(send("GET", base, null, reader).body());
            assertThat(overview.path("canMutate").asBoolean()).isFalse();
            JsonNode masked = json.readTree(send("GET", base + "/tasks/" + taskId, null, reader).body());
            assertThat(masked.path("payload").asString()).isEqualTo(OperatorApi.HIDDEN);
            assertThat(send("POST", base + "/topics/work/pause", "{}", reader).status()).isEqualTo(403);

            // Privileged user sees payload, canMutate=true, and mutation succeeds (audited).
            Map<String, String> writer = Map.of("X-User", "bob", "X-Roles", "OPS_VALUES,OPS_WRITE");
            JsonNode visible = json.readTree(send("GET", base + "/tasks/" + taskId, null, writer).body());
            assertThat(visible.path("payload").asString()).isEqualTo("secret-body");
            assertThat(send("POST", base + "/topics/work/pause", "{}", writer).status()).isEqualTo(200);

            assertThat(events).hasSize(2);
            assertThat(events.get(0).actor()).isEqualTo("alice");
            assertThat(events.get(0).allowed()).isFalse();
            assertThat(events.get(0).operation()).isEqualTo(TaskOperation.MUTATE_TOPIC);
            assertThat(events.get(1).actor()).isEqualTo("bob");
            assertThat(events.get(1).allowed()).isTrue();
            assertThat(events.get(1).action()).isEqualTo("pause");
        }
    }

    @Test
    void enforces_json_content_type_body_size_cap_and_api_security_headers() throws Exception {
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { }))
                .build()
                .start()) {
            assertThatThrownBy(() -> TaskHttpServer.builder(engine).maxBodyBytes(0))
                .isInstanceOf(IllegalArgumentException.class);

            try (TaskHttpServer server = TaskHttpServer.builder(engine)
                    .bind("127.0.0.1", 0)
                    .maxBodyBytes(32)
                    .build()
                    .start()) {

                String base = "http://127.0.0.1:" + server.port() + "/pgtasks/api";

                // Security headers on API responses
                Response overview = send("GET", base, null);
                assertThat(overview.status()).isEqualTo(200);
                assertThat(overview.header("Cache-Control")).isEqualTo("no-store");
                assertThat(overview.header("X-Content-Type-Options")).isEqualTo("nosniff");
                assertThat(overview.header("X-Frame-Options")).isEqualTo("DENY");
                assertThat(overview.header("Referrer-Policy")).isEqualTo("no-referrer");

                // Non-JSON or missing Content-Type on POST is rejected with 415
                assertThat(sendRaw("POST", base + "/topics/work/pause", "a=1", "application/x-www-form-urlencoded", Map.of()).status())
                    .isEqualTo(415);
                assertThat(sendRaw("POST", base + "/topics/work/pause", "{}", "text/plain", Map.of()).status())
                    .isEqualTo(415);
                assertThat(sendRaw("POST", base + "/topics/work/pause", null, null, Map.of()).status())
                    .isEqualTo(415);

                // application/json with charset parameter is accepted
                assertThat(sendRaw("POST", base + "/topics/work/pause", "{}", "application/json; charset=utf-8", Map.of()).status())
                    .isEqualTo(200);

                // Oversized body is rejected with 413 (both Content-Length and chunked transfer)
                String oversized = "{\"ids\":\"" + "1,".repeat(30) + "1\"}";
                assertThat(send("POST", base + "/topics/work/cancel", oversized).status()).isEqualTo(413);

                HttpURLConnection chunked = (HttpURLConnection) URI.create(base + "/topics/work/cancel").toURL().openConnection();
                chunked.setRequestMethod("POST");
                chunked.setRequestProperty("Content-Type", "application/json");
                chunked.setChunkedStreamingMode(16);
                chunked.setDoOutput(true);
                chunked.getOutputStream().write(oversized.getBytes(StandardCharsets.UTF_8));
                chunked.getOutputStream().close();
                assertThat(chunked.getResponseCode()).isEqualTo(413);
            }
        }
    }

    /** An error the handler doesn't expect, such as the database being down, still gets an answer rather than a dropped connection. */
    @Test
    void an_unexpected_error_is_answered_with_500() throws Exception {
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.eachTask(WORK, task -> { }))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine)
                 .callerResolver(exchange -> {
                     throw new IllegalStateException("no session store");
                 })
                 .build()
                 .start()) {

            Response response = send("GET", "http://127.0.0.1:" + server.port() + "/pgtasks/api", null);

            assertThat(response.status()).isEqualTo(500);
            assertThat(json.readTree(response.body()).path("error").asString()).isEqualTo("no session store");
        }
    }

    @Test
    void shows_a_running_task_s_progress_and_asks_it_to_stop() throws Exception {
        java.util.concurrent.CountDownLatch reported = new java.util.concurrent.CountDownLatch(1);
        try (TaskEngine engine = TaskEngine.builder()
                .store(new InMemoryTaskStore())
                .configure("work", tasks -> tasks.topic(WORK, batch -> batch.decide(task -> {
                    task.progress(0.25, "page 3/12");
                    reported.countDown();
                    Thread.sleep(Duration.ofMinutes(1));
                    return Decision.success();
                })))
                .build()
                .start();
             TaskHttpServer server = TaskHttpServer.builder(engine)
                 .bind("127.0.0.1", 0)
                 .basePath("/ops")
                 .build()
                 .start()) {

            String base = "http://127.0.0.1:" + server.port() + "/ops";
            long taskId = engine.tasks().independently().push(WORK, Insertion.APPEND, Creation.of("id-1", "payload")).id();
            assertThat(reported.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

            JsonNode task = awaitTask(base, taskId, node -> !node.path("progress").isNull() && !node.path("progress").isMissingNode());
            assertThat(task.path("state").asString()).isEqualTo("active");
            assertThat(task.path("progress").path("fraction").asDouble()).isEqualTo(0.25);
            assertThat(task.path("progress").path("message").asString()).as("masked like the payload").isEqualTo(TaskHttpHandler.HIDDEN);
            assertThat(task.path("progress").path("reportedAt").asString()).isNotEmpty();
            assertThat(task.path("cancelRequestedAt").isNull()).isTrue();

            JsonNode cancelled = json.readTree(send("POST", base + "/api/topics/work/cancel", "{\"ids\": \"" + taskId + "\"}").body());
            assertThat(cancelled.path("cancelled").asInt()).isZero();
            assertThat(cancelled.path("cancelling").asInt()).isOne();

            JsonNode finished = awaitTask(base, taskId, node -> node.path("finished").asBoolean());
            assertThat(finished.path("state").asString()).isEqualTo("cancelled");
            assertThat(finished.path("progress").isNull()).isTrue();
        }
    }

    private JsonNode awaitTask(String base, long taskId, java.util.function.Predicate<JsonNode> done) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (true) {
            JsonNode task = json.readTree(send("GET", base + "/api/tasks/" + taskId, null).body());
            if (done.test(task) || System.nanoTime() - until > 0) {
                return task;
            }
            Thread.sleep(20);
        }
    }
}
