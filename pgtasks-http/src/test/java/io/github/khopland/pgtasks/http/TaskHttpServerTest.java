package io.github.khopland.pgtasks.http;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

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

class TaskHttpServerTest {

    private static final TopicRef<String> WORK = TopicRef.of("work", String.class);
    private final JsonMapper json = JsonMapper.builder().build();

    private record Response(int status, String body, String csp) {
    }

    private Response send(String method, String url, String body) throws Exception {
        HttpURLConnection conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(5000);
        if (body != null) {
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json");
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            conn.getOutputStream().write(bytes);
        }
        int status = conn.getResponseCode();
        InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
        String text = stream == null ? "" : new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        return new Response(status, text, conn.getHeaderField("Content-Security-Policy"));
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
            JsonNode cancelled = json.readTree(send("POST", base + "/api/topics/work/cancel", "{\"ids\": \"" + taskId + "\"}").body());
            assertThat(cancelled.path("cancelled").asInt()).isEqualTo(1);

            // Finished tasks: the cancelled one is in history, and a search narrows it by outcome
            JsonNode finished = json.readTree(send("GET", base + "/api/topics/work/finished?outcome=cancelled&identifier=id-1", null).body());
            assertThat(finished.path("tasks").size()).isOne();
            assertThat(finished.path("tasks").get(0).path("state").asString()).isEqualTo("cancelled");
            assertThat(finished.path("tasks").get(0).path("finished").asBoolean()).isTrue();
            assertThat(finished.path("tasks").get(0).path("payload").asString()).isEqualTo(TaskHttpHandler.HIDDEN);
            assertThat(json.readTree(send("GET", base + "/api/topics/work/finished?outcome=succeeded", null).body())
                .path("tasks").size()).isZero();
            assertThat(send("GET", base + "/api/topics/work/finished?outcome=nonsense", null).status()).isEqualTo(400);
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
        }
    }
}
