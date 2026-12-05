package io.github.khopland.pgtasks.http;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.admin.TopicStatus;
import io.github.khopland.pgtasks.engine.EffectiveSettings;
import io.github.khopland.pgtasks.engine.EngineHealth;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.extension.OperatorView;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@link HttpHandler} serving the pgtasks web dashboard and JSON operator API over JDK
 * {@code HttpServer}, with no Spring dependency.
 *
 * <p>Mounted at a base path such as {@code /pgtasks}, it serves:
 * <ul>
 *   <li>{@code GET <basePath>/} and static assets ({@code app.js}, {@code app.css},
 *       {@code favicon.svg}, {@code config.json}) with strict CSP and frame headers;</li>
 *   <li>{@code <basePath>/api/...}: the full operator REST API matching the Spring Boot Actuator
 *       endpoint ({@code overview}, {@code topics/{topic}}, {@code dead-letters}, {@code tasks},
 *       {@code tasks/{id}}, {@code tasks/{id}/flow}, {@code extensions/{view}}, and mutating
 *       actions when not read-only).</li>
 * </ul>
 */
public final class TaskHttpHandler implements HttpHandler {

    static final String DASHBOARD_LOCATION = "META-INF/pgtasks/dashboard/";
    static final String HIDDEN = "******";
    private static final String CSP = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
        + "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    private static final Map<String, String> STATIC_FILES = Map.of(
        "index.html", "text/html;charset=UTF-8",
        "app.js", "text/javascript;charset=UTF-8",
        "app.css", "text/css;charset=UTF-8",
        "favicon.svg", "image/svg+xml");
    private static final int DEFAULT_PAGE = 50;
    private static final int FLOW_PAGE = 100;
    private static final Logger LOGGER = LoggerFactory.getLogger(TaskHttpHandler.class);

    private final TaskEngine engine;
    private final String basePath;
    private final boolean showValues;
    private final boolean readOnly;
    private final JsonMapper json;
    private final Map<String, byte[]> assets = new LinkedHashMap<>();

    private TaskHttpHandler(Builder builder) {
        this.engine = builder.engine;
        this.basePath = normalizeBasePath(builder.basePath);
        this.showValues = builder.showValues;
        this.readOnly = builder.readOnly;
        this.json = builder.json;
        ClassLoader loader = TaskHttpHandler.class.getClassLoader();
        STATIC_FILES.keySet().forEach(name -> assets.put(name, readAsset(loader, name)));
    }

    /** Starts building a {@link TaskHttpHandler} for the given engine. */
    public static Builder builder(TaskEngine engine) {
        return new Builder(engine);
    }

    /** The normalized base path (e.g. {@code /pgtasks}). */
    public String basePath() {
        return basePath;
    }

    /** Builds a {@link TaskHttpHandler}. */
    public static final class Builder {

        private final TaskEngine engine;
        private String basePath = "/pgtasks";
        private boolean showValues;
        private boolean readOnly;
        private JsonMapper json = JsonMapper.builder().build();

        private Builder(TaskEngine engine) {
            this.engine = Objects.requireNonNull(engine, "engine");
        }

        /** Base path where the dashboard is served (API lives at {@code <basePath>/api}); {@code /pgtasks} by default. */
        public Builder basePath(String basePath) {
            this.basePath = Objects.requireNonNull(basePath, "basePath");
            return this;
        }

        /** Whether payloads, outputs, headers, and error messages are visible; {@code false} by default. */
        public Builder showValues(boolean showValues) {
            this.showValues = showValues;
            return this;
        }

        /** When {@code true}, all mutating actions return 403 and the dashboard hides write buttons; {@code false} by default. */
        public Builder readOnly(boolean readOnly) {
            this.readOnly = readOnly;
            return this;
        }

        /** Custom Jackson 3 {@link JsonMapper} for API responses. */
        public Builder jsonMapper(JsonMapper json) {
            this.json = Objects.requireNonNull(json, "json");
            return this;
        }

        /** Builds the {@link TaskHttpHandler}. */
        public TaskHttpHandler build() {
            return new TaskHttpHandler(this);
        }
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getRawPath();
            String rest = stripPrefix(path, basePath);
            if (rest == null) {
                sendText(exchange, 404, "text/plain;charset=UTF-8", "Not found");
                return;
            }
            if (rest.equals("/api") || rest.startsWith("/api/")) {
                handleApi(exchange, rest.substring("/api".length()));
                return;
            }
            handleDashboard(exchange, rest);
        } catch (Exception e) {
            LOGGER.warn("Unhandled error serving {}: {}", exchange.getRequestURI(), e.getMessage(), e);
            sendJson(exchange, 500, Map.of("error", Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName())));
        }
    }

    private void handleDashboard(HttpExchange exchange, String rest) throws IOException {
        String method = exchange.getRequestMethod();
        if (!method.equals("GET") && !method.equals("HEAD")) {
            exchange.getResponseHeaders().set("Allow", "GET, HEAD");
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        if (rest.isEmpty()) {
            exchange.getResponseHeaders().set("Location", basePath + "/");
            exchange.sendResponseHeaders(302, -1);
            return;
        }
        String name = rest.equals("/") ? "index.html" : rest.substring(1);
        setSecurityHeaders(exchange);
        if (name.equals("config.json")) {
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            byte[] body = json.writeValueAsBytes(Map.of("endpoint", basePath + "/api"));
            sendBytes(exchange, 200, "application/json", body, method.equals("HEAD"));
            return;
        }
        String contentType = STATIC_FILES.get(name);
        byte[] content = assets.get(name);
        if (contentType == null || content == null) {
            sendText(exchange, 404, "text/plain;charset=UTF-8", "Not found");
            return;
        }
        exchange.getResponseHeaders().set("Cache-Control", "no-cache");
        sendBytes(exchange, 200, contentType, content, method.equals("HEAD"));
    }

    private void handleApi(HttpExchange exchange, String rest) throws IOException {
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        List<String> parts = splitSegments(rest);
        String method = exchange.getRequestMethod();
        Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
        try {
            Response response = switch (method + " " + parts.size()) {
                case "GET 0" -> overview();
                case "GET 2" -> read(parts.get(0), parts.get(1));
                case "GET 3" -> readPart(parts.get(0), parts.get(1), parts.get(2), query);
                case "POST 3" -> act(parts.get(0), parts.get(1), parts.get(2), readBody(exchange));
                case "DELETE 2" -> delete(parts.get(0), parts.get(1));
                default -> (method.equals("GET") || method.equals("POST") || method.equals("DELETE"))
                    ? Response.status(404) : Response.status(405);
            };
            if (response.body() == null) {
                exchange.sendResponseHeaders(response.status(), -1);
            } else {
                sendJson(exchange, response.status(), response.body());
            }
        } catch (BadRequest e) {
            sendJson(exchange, 400, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "invalid request")));
        }
    }

    private Response overview() {
        Map<String, Object> body = new LinkedHashMap<>();
        Map<String, List<String>> modules = new TreeMap<>();
        List<TopicStatus> statuses = engine.admin().topics();
        Map<String, String> viewErrors = new LinkedHashMap<>();
        Set<String> topicNames = new LinkedHashSet<>();
        statuses.forEach(s -> topicNames.add(s.name()));
        Map<String, Map<String, Object>> states = extensionStates(topicNames, viewErrors);
        List<Map<String, Object>> topics = statuses.stream().map(status -> {
            modules.computeIfAbsent(status.module() == null ? "(other nodes)" : status.module(), ignored -> new ArrayList<>())
                .add(status.name());
            return topic(status, states.getOrDefault(status.name(), Map.of()));
        }).toList();
        body.put("modules", modules);
        body.put("topics", topics);
        body.put("node", node());
        body.put("nodes", engine.admin().nodes().stream().map(TaskHttpHandler::node).toList());
        body.put("extensions", engine.operatorViews().stream().map(view -> {
            Map<String, Object> each = view(view, false);
            String error = viewErrors.get(view.name());
            if (error != null) {
                each.putIfAbsent("error", error);
            }
            return each;
        }).toList());
        if (!engine.engineSettings().isEmpty()) {
            Map<String, Object> settings = new TreeMap<>();
            engine.engineSettings().forEach((k, s) -> settings.put(k, setting(s)));
            body.put("settings", settings);
        }
        body.put("canMutate", !readOnly);
        return Response.ok(body);
    }

    private Response read(String kind, String name) {
        return switch (kind) {
            case "topics" -> engine.admin().topic(name).map(status -> {
                Map<String, String> viewErrors = new LinkedHashMap<>();
                Map<String, Object> body = topic(status, extensionStates(Set.of(name), viewErrors).getOrDefault(name, Map.of()));
                if (!viewErrors.isEmpty()) {
                    body.put("extensionErrors", viewErrors);
                }
                engine.effectiveSettings().stream().filter(s -> s.topic().equals(name)).findFirst()
                    .ifPresent(s -> body.put("settings", settings(s)));
                return Response.ok(body);
            }).orElseGet(() -> Response.status(404));
            case "tasks" -> number(name).flatMap(engine.admin()::find)
                .map(view -> Response.ok(task(view)))
                .orElseGet(() -> Response.status(404));
            case "extensions" -> view(name).map(view -> {
                Map<String, Object> body = view(view, true);
                return new Response(body.containsKey("error") ? 500 : 200, body);
            }).orElseGet(() -> Response.status(404));
            default -> Response.status(404);
        };
    }

    private Response readPart(String kind, String name, String part, Map<String, String> query) {
        if (kind.equals("tasks") && part.equals("flow")) {
            Optional<TaskView> found = number(name).flatMap(engine.admin()::find);
            if (found.isEmpty()) {
                return Response.status(404);
            }
            TaskView anchor = found.get();
            long rootId = anchor.rootId() != null ? anchor.rootId() : anchor.id();
            Integer rawLimit = intValue(query.get("limit"), "limit");
            int size = rawLimit == null ? FLOW_PAGE : Math.clamp(rawLimit, 1, 500);
            List<TaskView> all = engine.admin().flow(anchor.id(), size + 1);
            boolean truncated = all.size() > size;
            List<TaskView> page = truncated ? all.subList(0, size) : all;
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("rootId", rootId);
            body.put("tasks", page.stream().map(this::task).toList());
            body.put("truncated", truncated);
            return Response.ok(body);
        }
        if (!kind.equals("topics") || !Set.of("dead-letters", "tasks", "finished").contains(part)) {
            return Response.status(404);
        }
        if (engine.admin().topic(name).isEmpty()) {
            return Response.status(404);
        }
        Long after = longValue(query.get("after"), "after");
        Integer rawLimit = intValue(query.get("limit"), "limit");
        int size = rawLimit == null ? DEFAULT_PAGE : Math.clamp(rawLimit, 1, 1_000);
        if (part.equals("finished")) {
            FinishedQuery filter;
            try {
                filter = finishedFilter(query.get("identifier"), query.get("reference"), query.get("outcome"),
                    query.get("header"), query.get("createdFrom"), query.get("createdUntil"),
                    query.get("completedFrom"), query.get("completedUntil"), query.get("error"))
                    .after(after == null ? 0 : after);
            } catch (IllegalArgumentException | DateTimeParseException e) {
                throw new BadRequest(e.getMessage());
            }
            Map<String, Object> body = new LinkedHashMap<>();
            List<TaskView> page = engine.admin().finished(name, filter, size);
            body.put("tasks", page.stream().map(this::task).toList());
            body.put("next", page.size() == size ? page.getLast().id() : null);
            return Response.ok(body);
        }
        TaskQuery filter;
        try {
            filter = filter(TaskQuery.ALL, query.get("identifier"), query.get("reference"),
                part.equals("tasks") ? query.get("state") : null,
                query.get("header"), query.get("createdFrom"), query.get("createdUntil"),
                query.get("error"), query.get("failedFrom"), query.get("failedUntil"))
                .after(after == null ? 0 : after);
        } catch (IllegalArgumentException | DateTimeParseException e) {
            throw new BadRequest(e.getMessage());
        }
        Map<String, Object> body = new LinkedHashMap<>();
        if (part.equals("tasks")) {
            List<TaskView> page = engine.admin().tasks(name, filter, size);
            body.put("tasks", page.stream().map(this::task).toList());
            body.put("next", page.size() == size ? page.getLast().id() : null);
        } else {
            List<TaskView> page = engine.admin().deadLetters(name, filter, size);
            body.put("deadLetters", page.stream().map(this::task).toList());
            body.put("next", page.size() == size ? page.getLast().id() : null);
        }
        return Response.ok(body);
    }

    private Response act(String kind, String name, String action, Map<String, Object> body) {
        if (readOnly) {
            return Response.status(403);
        }
        if (kind.equals("extensions")) {
            return extensionAction(name, action, blankToNull(text(body, "key")), blankToNull(text(body, "topic")), params(body));
        }
        if (!kind.equals("topics")) {
            return Response.status(404);
        }
        if (!Set.of("revive", "discard", "release", "run-now", "cancel", "pause", "resume", "purge").contains(action)) {
            return Response.status(404);
        }
        if (engine.admin().topic(name).isEmpty()) {
            return Response.status(404);
        }
        List<Long> taskIds = parseIds(text(body, "ids"));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", name);
        out.put("action", action);
        switch (action) {
            case "revive", "discard" -> {
                TaskQuery query = deadLetterQuery(taskIds, text(body, "error"), text(body, "failedFrom"),
                    text(body, "failedUntil"), text(body, "all"), text(body, "identifier"));
                out.put(action.equals("revive") ? "revived" : "discarded",
                    action.equals("revive") ? engine.admin().revive(name, query) : engine.admin().discard(name, query));
            }
            case "release", "run-now", "cancel" -> {
                String only = blankToNull(text(body, "identifier"));
                if (taskIds == null && only == null && !"true".equalsIgnoreCase(text(body, "all"))) {
                    throw new BadRequest("Name the tasks: \"ids\", \"identifier\", or \"all\": \"true\"");
                }
                TaskQuery query = (taskIds == null ? TaskQuery.ALL : TaskQuery.ids(taskIds)).withIdentifier(only);
                switch (action) {
                    case "release" -> out.put("released", engine.admin().release(name, query));
                    case "run-now" -> out.put("madeReady", engine.admin().runNow(name, query));
                    default -> out.put("cancelled", engine.admin().cancel(name, query));
                }
            }
            case "pause" -> out.put("paused", engine.admin().pause(name));
            case "resume" -> out.put("resumed", engine.admin().resume(name));
            case "purge" -> {
                String outcome = text(body, "outcome");
                String before = text(body, "before");
                if (outcome == null || before == null) {
                    throw new BadRequest("purge needs outcome and before");
                }
                try {
                    out.put("purged", engine.admin().purge(name, Outcome.valueOf(outcome.toUpperCase(Locale.ROOT)), Instant.parse(before)));
                } catch (RuntimeException e) {
                    throw new BadRequest(e.getMessage());
                }
            }
            default -> throw new AssertionError("Unhandled action: " + action);
        }
        return Response.ok(out);
    }

    private Response extensionAction(String viewName, String action, @Nullable String key, @Nullable String topic,
                                     Map<String, String> params) {
        Optional<OperatorView> found = view(viewName);
        if (found.isEmpty()) {
            return Response.status(404);
        }
        OperatorView view = found.get();
        if ((key == null) == (topic == null)) {
            throw new BadRequest("Name what to " + action + ": a row's \"key\", or a \"topic\"");
        }
        Optional<OperatorView.Action> performed = view.actions().stream().filter(a -> a.name().equals(action)).findFirst();
        if (performed.isEmpty()) {
            return Response.status(404);
        }
        boolean offered;
        if (topic != null) {
            OperatorView.TopicState state = engine.admin().topic(topic).isPresent() ? view.topics(Set.of(topic)).get(topic) : null;
            offered = state != null && state.actions().contains(action);
        } else {
            offered = view.rows().stream().anyMatch(row -> row.key().equals(key) && row.actions().contains(action));
        }
        if (!offered) {
            return Response.status(404);
        }
        OperatorView.Action chosen = performed.get();
        Map<String, String> validated = new LinkedHashMap<>();
        Set<String> allowed = new LinkedHashSet<>();
        for (OperatorView.Parameter spec : chosen.parameters()) {
            allowed.add(spec.name());
            String value = params.get(spec.name());
            if (spec.required() && (value == null || value.isBlank())) {
                throw new BadRequest("Missing required parameter '" + spec.name() + "'");
            }
            if (value != null && !value.isBlank()) {
                if (!spec.options().isEmpty() && !spec.options().contains(value)) {
                    throw new BadRequest("Invalid value for '" + spec.name() + "': expected one of " + spec.options());
                }
                validated.put(spec.name(), value);
            }
        }
        for (String given : params.keySet()) {
            if (!allowed.contains(given)) {
                throw new BadRequest("Unknown parameter '" + given + "' for action '" + action + "'");
            }
        }
        String target = topic != null ? topic : Objects.requireNonNull(key);
        try {
            chosen.execute(target, Map.copyOf(validated));
        } catch (Exception e) {
            return new Response(409, Map.of("error", Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName())));
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("view", viewName);
        out.put("action", action);
        out.put(topic != null ? "topic" : "key", target);
        return Response.ok(out);
    }

    private Response delete(String kind, String name) {
        if (readOnly) {
            return Response.status(403);
        }
        if (!kind.equals("topics") || engine.admin().topic(name).isEmpty()) {
            return Response.status(404);
        }
        try {
            return Response.ok(Map.of("topic", name, "deletedTasks", engine.admin().deleteTopic(name)));
        } catch (IllegalStateException e) {
            return new Response(409, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "conflict")));
        }
    }

    private Optional<OperatorView> view(String name) {
        return engine.operatorViews().stream().filter(v -> v.name().equals(name)).findFirst();
    }

    private Map<String, Object> view(OperatorView view, boolean withRows) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", view.name());
        try {
            body.put("title", view.title());
            body.put("note", view.note());
            body.put("columns", view.columns().stream().map(col -> Map.<String, Object>of(
                "key", col.key(), "label", col.label(), "kind", col.kind().name().toLowerCase(Locale.ROOT))).toList());
            body.put("actions", view.actions().stream().map(TaskHttpHandler::action).toList());
            if (withRows) {
                body.put("rows", view.rows().stream().map(row -> {
                    Map<String, Object> each = new LinkedHashMap<>();
                    each.put("key", row.key());
                    Map<String, @Nullable Object> values = new LinkedHashMap<>();
                    row.values().forEach((k, v) -> values.put(k, jsonValue(v)));
                    each.put("values", values);
                    each.put("actions", List.copyOf(row.actions()));
                    return each;
                }).toList());
            }
        } catch (RuntimeException e) {
            Map<String, Object> failed = new LinkedHashMap<>();
            failed.put("name", view.name());
            failed.put("title", body.getOrDefault("title", view.name()));
            failed.put("error", e.getMessage() == null ? e.getClass().getSimpleName() : e.getClass().getSimpleName() + ": " + e.getMessage());
            return failed;
        }
        return body;
    }

    private static Map<String, Object> action(OperatorView.Action action) {
        Map<String, Object> each = new LinkedHashMap<>();
        each.put("name", action.name());
        each.put("label", action.label());
        each.put("confirm", action.confirm());
        if (!action.parameters().isEmpty()) {
            each.put("parameters", action.parameters().stream().map(param -> {
                Map<String, Object> field = new LinkedHashMap<>();
                field.put("name", param.name());
                field.put("label", param.label());
                field.put("required", param.required());
                field.put("placeholder", param.placeholder());
                field.put("options", param.options());
                field.put("defaultValue", param.defaultValue());
                return field;
            }).toList());
        }
        return each;
    }

    private Map<String, Map<String, Object>> extensionStates(Set<String> topics, Map<String, String> errors) {
        Map<String, Map<String, Object>> states = new LinkedHashMap<>();
        for (OperatorView view : engine.operatorViews()) {
            Map<String, OperatorView.Action> actions = new LinkedHashMap<>();
            Map<String, OperatorView.TopicState> said;
            try {
                said = view.topics(topics);
                view.actions().forEach(a -> actions.put(a.name(), a));
            } catch (RuntimeException e) {
                errors.put(view.name(), e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
                continue;
            }
            said.forEach((topic, state) -> {
                if (state == null || !topics.contains(topic)) {
                    return;
                }
                Map<String, Object> each = new LinkedHashMap<>();
                each.put("status", state.status());
                each.put("actions", state.actions().stream().map(actions::get).filter(Objects::nonNull).map(TaskHttpHandler::action).toList());
                states.computeIfAbsent(topic, ignored -> new LinkedHashMap<>()).put(view.name(), each);
            });
        }
        return states;
    }

    private Map<String, Object> node() {
        var health = engine.health();
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("name", health.node());
        node.put("id", health.nodeId());
        node.put("running", health.running());
        node.put("leader", health.leader());
        node.put("leaseTermSeconds", health.leaseTerm().toSeconds());
        node.put("processing", engine.processing().stream().sorted().toList());
        node.put("held", health.held().stream().map(held -> {
            Map<String, Object> each = new LinkedHashMap<>();
            each.put("topic", held.topic());
            each.put("gate", held.gate());
            each.put("reason", held.reason());
            each.put("since", held.since().toString());
            each.put("until", held.until().toString());
            return each;
        }).toList());
        node.put("failingJobs", health.jobs().stream().filter(EngineHealth.JobStatus::failing).map(job -> {
            Map<String, Object> each = new LinkedHashMap<>();
            each.put("name", job.name());
            each.put("failuresInARow", job.failuresInARow());
            each.put("lastFailure", text(job.lastFailure()));
            each.put("lastError", job.lastError());
            return each;
        }).toList());
        return node;
    }

    private static Map<String, Object> node(NodeView view) {
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("id", view.id());
        node.put("name", view.name());
        node.put("version", view.version());
        node.put("startedAt", text(view.startedAt()));
        node.put("heartbeatAt", text(view.heartbeatAt()));
        node.put("leases", view.leases());
        return node;
    }

    private static Map<String, Object> topic(TopicStatus status, Map<String, Object> extensions) {
        Map<String, Object> topic = new LinkedHashMap<>();
        topic.put("name", status.name());
        topic.put("module", status.module());
        topic.put("processing", status.processing());
        topic.put("pausedAt", text(status.pausedAt()));
        topic.put("extensions", extensions);
        QueueCounts counts = status.counts();
        if (counts != null) {
            Map<String, Object> queue = new LinkedHashMap<>();
            queue.put("scheduled", counts.scheduled());
            queue.put("retrying", counts.retrying());
            queue.put("ready", counts.ready());
            queue.put("active", counts.active());
            queue.put("suspended", counts.suspended());
            queue.put("deadLetters", counts.deadLetters());
            queue.put("due", counts.due());
            queue.put("failing", counts.failing());
            queue.put("oldestFailingAt", text(counts.oldestFailingAt()));
            queue.put("oldestReadyAt", text(counts.oldestReadyAt()));
            queue.put("countedAt", text(status.countedAt()));
            topic.put("queue", queue);
        }
        return topic;
    }

    private static Map<String, Object> settings(EffectiveSettings settings) {
        Map<String, Object> values = new TreeMap<>();
        settings.settings().forEach((k, s) -> values.put(k, setting(s)));
        return values;
    }

    private static Map<String, Object> setting(EffectiveSettings.Setting setting) {
        return Map.of("value", setting.value(), "source", setting.source().name().toLowerCase(Locale.ROOT).replace('_', '-'));
    }

    private Map<String, Object> task(TaskView view) {
        Map<String, Object> task = new LinkedHashMap<>();
        task.put("id", view.id());
        task.put("topic", view.topic());
        task.put("identifier", view.identifier());
        task.put("state", view.state());
        task.put("finished", view.finished());
        task.put("attempt", view.attempt());
        task.put("runAt", text(view.runAt()));
        task.put("priority", view.priority());
        task.put("node", view.nodeId());
        task.put("failures", view.failures());
        task.put("firstFailedAt", text(view.firstFailedAt()));
        task.put("reference", view.reference());
        task.put("parentId", view.parentId());
        task.put("rootId", view.rootId());
        task.put("payloadType", view.payloadType());
        task.put("payload", view.payload() == null ? null : showValues ? view.payload() : HIDDEN);
        task.put("output", view.output() == null ? null : showValues ? view.output() : HIDDEN);
        task.put("error", errorValue(view.error()));
        task.put("previousOutcome", view.previousOutcome());
        task.put("createdAt", text(view.createdAt()));
        task.put("completedAt", text(view.completedAt()));
        Map<String, String> headers = new LinkedHashMap<>();
        view.headers().forEach((k, v) -> headers.put(k, showValues ? v : HIDDEN));
        task.put("headers", headers);
        return task;
    }

    private @Nullable Object errorValue(@Nullable String raw) {
        if (raw == null) {
            return null;
        }
        try {
            JsonNode tree = json.readTree(raw);
            if (!tree.isObject()) {
                return showValues ? raw : HIDDEN;
            }
            Map<String, @Nullable Object> map = new LinkedHashMap<>();
            if (tree.has("type")) {
                map.put("type", tree.get("type").asString());
            }
            if (tree.has("message")) {
                map.put("message", showValues ? tree.get("message").asString() : HIDDEN);
            }
            if (showValues && tree.has("stack")) {
                map.put("stack", tree.get("stack").asString());
            }
            return map;
        } catch (JacksonException e) {
            return showValues ? raw : HIDDEN;
        }
    }

    private static TaskQuery deadLetterQuery(@Nullable List<Long> taskIds, @Nullable String error, @Nullable String failedFrom,
                                             @Nullable String failedUntil, @Nullable String all, @Nullable String identifier) {
        String only = blankToNull(identifier);
        String err = blankToNull(error);
        String from = blankToNull(failedFrom);
        String until = blankToNull(failedUntil);
        boolean filtered = err != null || from != null || until != null || only != null;
        if (taskIds != null) {
            return TaskQuery.ids(taskIds).withIdentifier(only);
        }
        if (!filtered && !"true".equalsIgnoreCase(all)) {
            throw new BadRequest("Name the dead letters: \"ids\", or \"identifier\", \"error\", \"failedFrom\" and \"failedUntil\", or \"all\": \"true\"");
        }
        try {
            return TaskQuery.ALL.withIdentifier(only).withError(err)
                .failedBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()));
        } catch (DateTimeParseException e) {
            throw new BadRequest(e.getMessage());
        }
    }

    private static TaskQuery filter(TaskQuery query, @Nullable String identifier, @Nullable String reference, @Nullable String state,
                                    @Nullable String header, @Nullable String createdFrom, @Nullable String createdUntil,
                                    @Nullable String error, @Nullable String failedFrom, @Nullable String failedUntil) {
        String from = blankToNull(createdFrom), until = blankToNull(createdUntil), states = blankToNull(state), pair = blankToNull(header);
        String fFrom = blankToNull(failedFrom), fUntil = blankToNull(failedUntil);
        TaskQuery narrowed = query.withIdentifier(blankToNull(identifier)).withReference(blankToNull(reference))
            .withError(blankToNull(error))
            .createdBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()))
            .failedBetween(fFrom == null ? null : Instant.parse(fFrom.strip()), fUntil == null ? null : Instant.parse(fUntil.strip()));
        if (states != null) {
            narrowed = narrowed.inStates(Arrays.stream(states.split(",")).map(String::strip).filter(s -> !s.isEmpty()).map(QueueState::of).toList());
        }
        if (pair != null) {
            int eq = pair.indexOf('=');
            if (eq < 1) {
                throw new IllegalArgumentException("header is name=value");
            }
            narrowed = narrowed.withHeader(pair.substring(0, eq).strip(), pair.substring(eq + 1));
        }
        return narrowed;
    }

    private static FinishedQuery finishedFilter(@Nullable String identifier, @Nullable String reference, @Nullable String outcome,
                                                @Nullable String header, @Nullable String createdFrom, @Nullable String createdUntil,
                                                @Nullable String completedFrom, @Nullable String completedUntil, @Nullable String error) {
        String from = blankToNull(createdFrom), until = blankToNull(createdUntil);
        String cFrom = blankToNull(completedFrom), cUntil = blankToNull(completedUntil);
        String outcomes = blankToNull(outcome), pair = blankToNull(header);
        FinishedQuery narrowed = FinishedQuery.ALL.withIdentifier(blankToNull(identifier)).withReference(blankToNull(reference))
            .withError(blankToNull(error))
            .createdBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()))
            .completedBetween(cFrom == null ? null : Instant.parse(cFrom.strip()), cUntil == null ? null : Instant.parse(cUntil.strip()));
        if (outcomes != null) {
            narrowed = narrowed.inOutcomes(Arrays.stream(outcomes.split(",")).map(String::strip).filter(s -> !s.isEmpty())
                .map(TaskHttpHandler::outcome).toList());
        }
        if (pair != null) {
            int eq = pair.indexOf('=');
            if (eq < 1) {
                throw new IllegalArgumentException("header is name=value");
            }
            narrowed = narrowed.withHeader(pair.substring(0, eq).strip(), pair.substring(eq + 1));
        }
        return narrowed;
    }

    private static Outcome outcome(String value) {
        try {
            return Outcome.valueOf(value.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown outcome '" + value + "'");
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> readBody(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readAllBytes();
        if (bytes.length == 0) {
            return Map.of();
        }
        try {
            Object parsed = json.readValue(bytes, Object.class);
            if (parsed instanceof Map<?, ?> map) {
                return (Map<String, Object>) map;
            }
        } catch (JacksonException e) {
            throw new BadRequest("The body is not JSON: " + e.getOriginalMessage());
        }
        throw new BadRequest("The body must be a JSON object");
    }

    private static @Nullable List<Long> parseIds(@Nullable String ids) {
        if (ids == null || ids.isBlank()) {
            return null;
        }
        try {
            return Arrays.stream(ids.split(",")).map(String::strip).map(Long::valueOf).toList();
        } catch (NumberFormatException e) {
            throw new BadRequest("ids must be a comma-separated list of task ids");
        }
    }

    private static Map<String, String> params(Map<String, Object> body) {
        Object raw = body.get("params");
        if (raw == null) {
            return Map.of();
        }
        if (!(raw instanceof Map<?, ?> map)) {
            throw new BadRequest("params must be a JSON object of string values");
        }
        Map<String, String> result = new LinkedHashMap<>();
        map.forEach((k, v) -> {
            if (k != null && v != null) {
                result.put(String.valueOf(k), String.valueOf(v));
            }
        });
        return result;
    }

    private static @Nullable String text(Map<String, Object> body, String key) {
        Object val = body.get(key);
        return val == null ? null : String.valueOf(val);
    }

    private static @Nullable String text(@Nullable Instant instant) {
        return instant == null ? null : instant.toString();
    }

    private static @Nullable Object jsonValue(@Nullable Object value) {
        return value == null || value instanceof String || value instanceof Number || value instanceof Boolean ? value : value.toString();
    }

    private static @Nullable String blankToNull(@Nullable String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static Optional<Long> number(String text) {
        try {
            return Optional.of(Long.valueOf(text));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    private static @Nullable Long longValue(@Nullable String value, String name) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Long.valueOf(value.strip());
        } catch (NumberFormatException e) {
            throw new BadRequest(name + " must be a whole number");
        }
    }

    private static @Nullable Integer intValue(@Nullable String value, String name) {
        Long n = longValue(value, name);
        if (n != null && (n > Integer.MAX_VALUE || n < Integer.MIN_VALUE)) {
            throw new BadRequest(name + " is too large");
        }
        return n == null ? null : n.intValue();
    }

    private static String normalizeBasePath(String path) {
        String trimmed = path.strip();
        if (!trimmed.startsWith("/")) {
            trimmed = "/" + trimmed;
        }
        while (trimmed.length() > 1 && trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed.equals("/") ? "" : trimmed;
    }

    private static @Nullable String stripPrefix(String path, String prefix) {
        if (prefix.isEmpty()) {
            return path;
        }
        if (!path.startsWith(prefix)) {
            return null;
        }
        String rest = path.substring(prefix.length());
        return (rest.isEmpty() || rest.startsWith("/")) ? rest : null;
    }

    private static List<String> splitSegments(String rest) {
        List<String> parts = new ArrayList<>();
        for (String part : rest.split("/", -1)) {
            if (!part.isEmpty()) {
                parts.add(URLDecoder.decode(part, StandardCharsets.UTF_8));
            }
        }
        return parts;
    }

    private static Map<String, String> parseQuery(@Nullable String rawQuery) {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return Map.of();
        }
        Map<String, String> params = new LinkedHashMap<>();
        for (String pair : rawQuery.split("&", -1)) {
            if (pair.isEmpty()) {
                continue;
            }
            int eq = pair.indexOf('=');
            if (eq < 0) {
                params.put(URLDecoder.decode(pair, StandardCharsets.UTF_8), "");
            } else {
                params.put(URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8),
                    URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
            }
        }
        return params;
    }

    private static byte[] readAsset(ClassLoader loader, String name) {
        try (InputStream in = loader.getResourceAsStream(DASHBOARD_LOCATION + name)) {
            if (in == null) {
                throw new IllegalStateException("Dashboard asset missing from classpath: " + DASHBOARD_LOCATION + name);
            }
            return in.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void setSecurityHeaders(HttpExchange exchange) {
        exchange.getResponseHeaders().set("Content-Security-Policy", CSP);
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.getResponseHeaders().set("X-Frame-Options", "DENY");
        exchange.getResponseHeaders().set("Referrer-Policy", "no-referrer");
    }

    private void sendJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = json.writeValueAsBytes(body);
        sendBytes(exchange, status, "application/json", bytes, false);
    }

    private static void sendText(HttpExchange exchange, int status, String contentType, String text) throws IOException {
        sendBytes(exchange, status, contentType, text.getBytes(StandardCharsets.UTF_8), false);
    }

    private static void sendBytes(HttpExchange exchange, int status, String contentType, byte[] bytes, boolean head) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", contentType);
        if (head) {
            exchange.sendResponseHeaders(status, -1);
            return;
        }
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private record Response(int status, @Nullable Object body) {
        static Response ok(Object body) {
            return new Response(200, body);
        }

        static Response status(int status) {
            return new Response(status, null);
        }
    }

    private static final class BadRequest extends RuntimeException {
        BadRequest(@Nullable String message) {
            super(message);
        }
    }
}
