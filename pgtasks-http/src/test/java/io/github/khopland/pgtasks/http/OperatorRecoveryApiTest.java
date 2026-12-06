package io.github.khopland.pgtasks.http;

import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Creation;
import io.github.khopland.pgtasks.Decision;
import io.github.khopland.pgtasks.Insertion;
import io.github.khopland.pgtasks.PayloadCodec;
import io.github.khopland.pgtasks.TopicRef;
import io.github.khopland.pgtasks.engine.Retry;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.TaskTester;
import io.github.khopland.pgtasks.memory.InMemoryTaskStore;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/** The operator API's recovery endpoints: edit a dead letter's payload and revive it, replay a task, search every topic. */
class OperatorRecoveryApiTest {

    private static final TopicRef<Integer> AMOUNTS = TopicRef.of("amounts", Integer.class);
    private static final Map<String, String> READER = Map.of("X-User", "alice", "X-Roles", "OPS_READ");
    private static final Map<String, String> WRITER = Map.of("X-User", "bob", "X-Roles", "OPS_WRITE");
    private static final Map<String, String> OPERATOR = Map.of("X-User", "carol", "X-Roles", "OPS_VALUES,OPS_WRITE");

    private final JsonMapper json = JsonMapper.builder().build();
    private final List<TaskAuditEvent> events = new CopyOnWriteArrayList<>();
    private @Nullable TaskEngine engine;
    private @Nullable TaskHttpServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.close();
        }
        if (engine != null) {
            engine.close();
        }
    }

    private record Response(int status, String body) {
    }

    /** A topic of amounts whose handler dead-letters a negative one at once, behind a role-based API. */
    private String start(boolean readOnly) {
        engine = TaskEngine.builder()
            .store(new InMemoryTaskStore())
            .configure("module", tasks -> tasks
                .codec(Integer.class, PayloadCodec.of(String::valueOf, Integer::valueOf))
                .topic(AMOUNTS, batch -> batch.decide(task -> task.payload() < 0 ? Decision.failed("negative amount") : Decision.success()),
                    topic -> topic.retry(Retry.none())))
            .build()
            .start();
        OperatorAuthorizer roles = OperatorAuthorizer.roles(false, Set.of("OPS_VALUES"), Set.of("OPS_WRITE"));
        server = TaskHttpServer.builder(engine)
            .bind("127.0.0.1", 0)
            .authorizer(readOnly ? (request, caller) -> !request.operation().isMutating() && roles.isAllowed(request, caller) : roles)
            .callerResolver(exchange -> {
                String user = exchange.getRequestHeaders().getFirst("X-User");
                String raw = exchange.getRequestHeaders().getFirst("X-Roles");
                return user == null ? OperatorCaller.ANONYMOUS
                    : OperatorCaller.of(user, raw == null ? Set.of() : Arrays.stream(raw.split(",")).collect(Collectors.toSet()));
            })
            .auditListener(events::add)
            .maxBodyBytes(256)
            .build()
            .start();
        return "http://127.0.0.1:" + server.port() + "/pgtasks/api";
    }

    private long push(int amount) {
        long id = engine.tasks().independently().push(AMOUNTS, Insertion.APPEND,
            Creation.of("order-" + Math.abs(amount), amount).withReference("req-" + Math.abs(amount))).id();
        TaskTester.of(engine).awaitIdle();
        return id;
    }

    private Response send(String method, String url, @Nullable String body, Map<String, String> headers) throws Exception {
        return send(method, url, body, body == null ? null : "application/json", headers);
    }

    private Response send(String method, String url, @Nullable String body, @Nullable String contentType, Map<String, String> headers)
        throws Exception {
        HttpURLConnection connection = (HttpURLConnection) URI.create(url).toURL().openConnection();
        connection.setRequestMethod(method);
        if (contentType != null) {
            connection.setRequestProperty("Content-Type", contentType);
        }
        headers.forEach(connection::setRequestProperty);
        if (body != null) {
            connection.setDoOutput(true);
            connection.getOutputStream().write(body.getBytes(StandardCharsets.UTF_8));
        }
        int status = connection.getResponseCode();
        InputStream stream = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
        return new Response(status, stream == null ? "" : new String(stream.readAllBytes(), StandardCharsets.UTF_8));
    }

    @Test
    void a_dead_letter_is_revived_with_an_edited_payload_and_the_audit_record_holds_no_payload() throws Exception {
        String base = start(false);
        long id = push(-5);
        String revive = base + "/tasks/" + id + "/revive-with-payload";

        Response refused = send("POST", revive, "{\"payload\": \"five\"}", OPERATOR);
        assertThat(refused.status()).isEqualTo(400);
        assertThat(json.readTree(refused.body()).path("error").asString()).contains("doesn't decode with the codec of amounts");
        assertThat(engine.admin().find(id).orElseThrow().payload()).as("nothing changed").isEqualTo("-5");

        Response revived = send("POST", revive, "{\"payload\": \"5\"}", OPERATOR);
        assertThat(revived.status()).isEqualTo(200);
        assertThat(json.readTree(revived.body()).path("revived").asBoolean()).isTrue();
        TaskTester.of(engine).awaitIdle();
        assertThat(engine.admin().find(id).orElseThrow().state()).isEqualTo("succeeded");
        assertThat(engine.admin().find(id).orElseThrow().payload()).isEqualTo("5");

        assertThat(send("POST", revive, "{\"payload\": \"6\"}", OPERATOR).status()).as("no longer a dead letter").isEqualTo(409);

        assertThat(events).hasSize(3).allSatisfy(event -> {
            assertThat(event.operation()).isEqualTo(TaskOperation.MUTATE_TASKS);
            assertThat(event.action()).isEqualTo("revive-with-payload");
            assertThat(event.topic()).isEqualTo("amounts");
            assertThat(event.actor()).isEqualTo("carol");
            assertThat(event.allowed()).isTrue();
            assertThat(event.parameters()).containsEntry("payloadEdited", true).containsEntry("id", String.valueOf(id))
                .containsKeys("previousPayloadSha256", "payloadSha256");
            assertThat(event.parameters().toString() + event.outcome()).doesNotContain("five");
        });
        assertThat(events.get(0).outcome()).isEqualTo(Map.of("error", "the payload was refused"));
        assertThat(events.get(1).parameters()).containsEntry("previousPayloadLength", 2).containsEntry("payloadLength", 1)
            .containsEntry("payloadSha256", "ef2d127de37b942baad06145e54b0c619a1f22327b2ebbcfbec78f5564afe39d");
        assertThat(events.get(1).outcome()).isEqualTo(Map.of("topic", "amounts", "action", "revive-with-payload", "id", id, "revived", true));
    }

    @Test
    void editing_a_payload_takes_the_right_to_write_and_to_see_values() throws Exception {
        String base = start(false);
        long id = push(-5);
        String revive = base + "/tasks/" + id + "/revive-with-payload";

        assertThat(send("POST", revive, "{\"payload\": \"5\"}", READER).status()).isEqualTo(403);
        assertThat(send("POST", revive, "{\"payload\": \"5\"}", WRITER).status()).as("may write, but not see payloads").isEqualTo(403);
        assertThat(send("POST", base + "/tasks/999999/revive-with-payload", "{\"payload\": \"5\"}", READER).status())
            .as("no hint whether a task exists").isEqualTo(403);
        assertThat(send("POST", base + "/tasks/999999/revive-with-payload", "{\"payload\": \"5\"}", OPERATOR).status()).isEqualTo(404);
        assertThat(send("POST", revive, "{}", OPERATOR).status()).as("no payload").isEqualTo(400);
        assertThat(send("POST", revive, "{\"payload\": {\"amount\": 5}}", OPERATOR).status()).as("not text").isEqualTo(400);
        assertThat(send("POST", revive, "{\"payload\": \"5\"}", "text/plain", OPERATOR).status()).isEqualTo(415);
        assertThat(send("POST", revive, "{\"payload\": \"" + "1".repeat(300) + "\"}", OPERATOR).status()).isEqualTo(413);

        assertThat(engine.admin().find(id).orElseThrow().state()).isEqualTo("dead_letter");
        assertThat(events).filteredOn(event -> !event.allowed()).extracting(TaskAuditEvent::actor).containsExactly("alice", "bob", "alice");
        assertThat(events).filteredOn(event -> !event.allowed()).allSatisfy(event -> {
            assertThat(event.operation()).isEqualTo(TaskOperation.MUTATE_TASKS);
            assertThat(event.outcome()).isEqualTo("forbidden");
        });
    }

    @Test
    void a_task_is_replayed_as_a_child_of_the_original() throws Exception {
        String base = start(false);
        long original = push(3);

        assertThat(send("POST", base + "/tasks/" + original + "/replay", "{}", READER).status()).isEqualTo(403);
        Response replayed = send("POST", base + "/tasks/" + original + "/replay", "{}", WRITER);
        assertThat(replayed.status()).isEqualTo(200);
        long copy = json.readTree(replayed.body()).path("replayed").asLong();
        TaskTester.of(engine).awaitIdle();

        JsonNode flow = json.readTree(send("GET", base + "/tasks/" + original + "/flow", null, WRITER).body());
        assertThat(flow.path("tasks").findValuesAsString("id")).containsExactly(String.valueOf(original), String.valueOf(copy));
        assertThat(engine.admin().find(copy).orElseThrow().parentId()).isEqualTo(original);

        engine.admin().pause("amounts");
        long queued = engine.tasks().independently().push(AMOUNTS, "queued", 1).id();
        assertThat(send("POST", base + "/tasks/" + queued + "/replay", "{}", WRITER).status()).as("will still run").isEqualTo(409);
        assertThat(send("POST", base + "/tasks/" + original + "/unknown", "{}", WRITER).status()).isEqualTo(404);

        assertThat(events).extracting(TaskAuditEvent::action).containsExactly("replay", "replay", "replay");
        assertThat(events).extracting(TaskAuditEvent::allowed).containsExactly(false, true, true);
        assertThat(events.get(1).outcome()).isEqualTo(Map.of("topic", "amounts", "action", "replay", "id", original, "replayed", copy));
    }

    @Test
    void read_only_refuses_both_actions() throws Exception {
        String base = start(true);
        long id = push(-5);

        assertThat(json.readTree(send("GET", base, null, OPERATOR).body()).path("canMutate").asBoolean()).isFalse();
        assertThat(send("POST", base + "/tasks/" + id + "/revive-with-payload", "{\"payload\": \"5\"}", OPERATOR).status()).isEqualTo(403);
        assertThat(send("POST", base + "/tasks/" + id + "/replay", "{}", OPERATOR).status()).isEqualTo(403);
        assertThat(engine.admin().search(io.github.khopland.pgtasks.admin.TaskSearch.byIdentifier("order-5"), 10)).hasSize(1);
    }

    @Test
    void a_search_finds_tasks_of_every_topic_and_masks_their_values() throws Exception {
        String base = start(false);
        long first = push(7);
        long second = push(-7);
        push(8);

        JsonNode found = json.readTree(send("GET", base + "/tasks?reference=req-7", null, READER).body());
        assertThat(found.path("tasks").findValuesAsString("id")).containsExactly(String.valueOf(second), String.valueOf(first));
        assertThat(found.path("tasks").get(0).path("state").asString()).isEqualTo("dead_letter");
        assertThat(found.path("tasks").get(0).path("payload").asString()).isEqualTo(OperatorApi.HIDDEN);
        assertThat(found.path("next").isNull()).isTrue();

        JsonNode page = json.readTree(send("GET", base + "/tasks?identifier=order-7&limit=1", null, OPERATOR).body());
        assertThat(page.path("tasks").findValuesAsString("id")).containsExactly(String.valueOf(second));
        assertThat(page.path("tasks").get(0).path("payload").asString()).isEqualTo("-7");
        assertThat(page.path("next").asLong()).isEqualTo(second);
        JsonNode next = json.readTree(send("GET", base + "/tasks?identifier=order-7&limit=1&before=" + second, null, OPERATOR).body());
        assertThat(next.path("tasks").findValuesAsString("id")).containsExactly(String.valueOf(first));

        assertThat(send("GET", base + "/tasks", null, READER).status()).isEqualTo(400);
        assertThat(send("GET", base + "/tasks?reference=x&limit=many", null, READER).status()).isEqualTo(400);
        assertThat(send("GET", base + "/nodes", null, READER).status()).isEqualTo(404);
    }
}
