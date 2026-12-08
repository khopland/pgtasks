package io.github.khopland.pgtasks.http;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.admin.FinishedQuery;
import io.github.khopland.pgtasks.admin.NodeView;
import io.github.khopland.pgtasks.admin.QueueCounts;
import io.github.khopland.pgtasks.admin.QueueState;
import io.github.khopland.pgtasks.admin.TaskProgress;
import io.github.khopland.pgtasks.admin.TaskQuery;
import io.github.khopland.pgtasks.admin.TaskSearch;
import io.github.khopland.pgtasks.admin.TaskView;
import io.github.khopland.pgtasks.admin.TopicStatus;
import io.github.khopland.pgtasks.engine.EffectiveSettings;
import io.github.khopland.pgtasks.engine.EngineHealth;
import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.engine.extension.OperatorView;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Transport-agnostic operator REST API core shared by {@link TaskHttpHandler} (standalone JDK
 * {@code HttpServer}), the Spring Boot Actuator {@code tasks} endpoint, and the Spring dashboard
 * API.
 *
 * <p>Handles routing, JSON-ready response shaping, sensitive value redaction, authorization via
 * {@link OperatorAuthorizer}, audit logging via {@link TaskAuditListener}, and extension
 * {@link OperatorView} rendering and parameterized action execution.
 */
public final class OperatorApi {

    /** Placeholder returned for masked payloads, outputs, header values, and error messages. */
    public static final String HIDDEN = "******";

    static final int OK = 200;
    static final int BAD_REQUEST = 400;
    static final int FORBIDDEN = 403;
    static final int NOT_FOUND = 404;
    static final int METHOD_NOT_ALLOWED = 405;
    static final int CONFLICT = 409;
    static final int INTERNAL_SERVER_ERROR = 500;

    private static final int DEFAULT_PAGE = 50;
    private static final int FLOW_PAGE = 100;
    private static final Logger LOGGER = LoggerFactory.getLogger(OperatorApi.class);

    private final TaskEngine engine;
    private final OperatorAuthorizer authorizer;
    private final List<TaskAuditListener> auditListeners;
    /** Views whose last call failed: one that keeps failing is logged in full once, not on every request. */
    private final Set<String> failingViews = ConcurrentHashMap.newKeySet();

    private OperatorApi(Builder builder) {
        this.engine = builder.engine;
        this.authorizer = builder.authorizer;
        this.auditListeners = List.copyOf(builder.auditListeners);
    }

    /** Starts building an {@link OperatorApi} for {@code engine}. */
    public static Builder builder(TaskEngine engine) {
        return new Builder(engine);
    }

    /** Builds an {@link OperatorApi}. */
    public static final class Builder {

        private final TaskEngine engine;
        private OperatorAuthorizer authorizer = OperatorAuthorizer.defaults(false, false);
        private final List<TaskAuditListener> auditListeners = new ArrayList<>();

        private Builder(TaskEngine engine) {
            this.engine = Objects.requireNonNull(engine, "engine");
        }

        /** Sets the authorization policy; defaults to hiding sensitive values and allowing mutations. */
        public Builder authorizer(OperatorAuthorizer authorizer) {
            this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
            return this;
        }

        /** Adds an audit listener notified of every mutating action and every denied request. */
        public Builder auditListener(TaskAuditListener listener) {
            this.auditListeners.add(Objects.requireNonNull(listener, "listener"));
            return this;
        }

        /** Adds multiple audit listeners in order. */
        public Builder auditListeners(List<TaskAuditListener> listeners) {
            Objects.requireNonNull(listeners, "listeners").forEach(this::auditListener);
            return this;
        }

        /** Builds the immutable {@link OperatorApi}. */
        public OperatorApi build() {
            return new OperatorApi(this);
        }
    }

    /**
     * Dispatches an HTTP-style operator request by method, decoded path segments (relative to the
     * API root), query parameters, JSON object body, and caller.
     */
    public OperatorResponse dispatch(String method, List<String> segments, Map<String, String> query,
                                     Map<String, Object> body, @Nullable OperatorCaller caller) {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(segments, "segments");
        Objects.requireNonNull(query, "query");
        Objects.requireNonNull(body, "body");
        return switch (method + " " + segments.size()) {
            case "GET 0" -> overview(caller);
            case "GET 1" -> search(segments.get(0), query, caller);
            case "GET 2" -> read(segments.get(0), segments.get(1), caller);
            case "GET 3" -> readPart(segments.get(0), segments.get(1), segments.get(2), query, caller);
            case "POST 3" -> act(segments.get(0), segments.get(1), segments.get(2), body, caller);
            case "DELETE 2" -> delete(segments.get(0), segments.get(1), caller);
            default -> (method.equals("GET") || method.equals("POST") || method.equals("DELETE"))
                ? notFound() : OperatorResponse.status(METHOD_NOT_ALLOWED);
        };
    }

    /** {@code GET /}: topics by module, this node and every node, extension views, and engine settings. */
    public OperatorResponse overview(@Nullable OperatorCaller caller) {
        OperatorCaller effective = effectiveCaller(caller);
        if (!authorizeRead(TaskOperationRequest.overview(), effective, "overview", Map.of())) {
            return forbidden();
        }
        Map<String, Object> body = new LinkedHashMap<>();
        Map<String, List<String>> modules = new TreeMap<>();
        List<TopicStatus> statuses = engine.admin().topics();
        Set<String> owners = Set.copyOf(engine.extensions());
        Map<String, String> viewErrors = new LinkedHashMap<>();
        Map<String, Map<String, Object>> states = extensionStates(
            statuses.stream().map(TopicStatus::name).collect(Collectors.toCollection(LinkedHashSet::new)), viewErrors);
        List<Map<String, Object>> topics = statuses.stream().map(status -> {
            modules.computeIfAbsent(status.module() == null ? "(other nodes)" : status.module(), ignored -> new ArrayList<>())
                .add(status.name());
            return topic(status, states.getOrDefault(status.name(), Map.of()), owners);
        }).toList();
        body.put("modules", modules);
        body.put("topics", topics);
        body.put("node", node());
        body.put("nodes", engine.admin().nodes().stream().map(OperatorApi::node).toList());
        body.put("extensions", engine.operatorViews().stream().map(view -> {
            Map<String, Object> each = view(view, false, false);
            String error = viewErrors.get(view.name());
            if (error != null) {
                each.putIfAbsent("error", error);
            }
            return each;
        }).toList());
        if (!engine.engineSettings().isEmpty()) {
            Map<String, Object> settings = new TreeMap<>();
            engine.engineSettings().forEach((key, setting) -> settings.put(key, setting(setting)));
            body.put("settings", settings);
        }
        body.put("canMutate", canMutate(effective));
        return OperatorResponse.ok(body);
    }

    /**
     * {@code GET /tasks?reference=&identifier=&before=&limit=}: the tasks of every topic with a
     * reference, an identifier or both, unfinished and finished alike, highest id first. Tasks of
     * topics the caller may not read are left out; {@code next} is the {@code before} of the next page.
     */
    public OperatorResponse search(String kind, Map<String, String> query, @Nullable OperatorCaller caller) {
        if (!kind.equals("tasks")) {
            return notFound();
        }
        OperatorCaller effective = effectiveCaller(caller);
        String reference = blankToNull(query.get("reference"));
        String identifier = blankToNull(query.get("identifier"));
        Map<String, Object> auditParams = new LinkedHashMap<>();
        putIfPresent(auditParams, "reference", reference);
        putIfPresent(auditParams, "identifier", identifier);
        if (!authorizeRead(TaskOperationRequest.readTask(null), effective, "search", auditParams)) {
            return forbidden();
        }
        if (reference == null && identifier == null) {
            return badRequest("Search by \"reference\", \"identifier\", or both");
        }
        Integer rawLimit;
        Long before;
        try {
            rawLimit = intValue(query.get("limit"), "limit");
            before = longValue(query.get("before"), "before");
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        TaskSearch search = (reference != null ? TaskSearch.byReference(reference) : TaskSearch.byIdentifier(Objects.requireNonNull(identifier)))
            .withIdentifier(identifier).withReference(reference);
        if (before != null) {
            if (before < 1) {
                return badRequest("before is a task id, at least 1");
            }
            search = search.before(before);
        }
        int size = rawLimit == null ? DEFAULT_PAGE : Math.clamp(rawLimit, 1, 500);
        List<TaskView> fetched = engine.admin().search(search, size + 1);
        boolean hasMore = fetched.size() > size;
        List<TaskView> page = hasMore ? fetched.subList(0, size) : fetched;
        Map<String, Boolean> readableTopics = new LinkedHashMap<>();
        Map<String, Boolean> valueTopics = new LinkedHashMap<>();
        List<Map<String, Object>> tasks = new ArrayList<>();
        for (TaskView each : page) {
            if (!readableTopics.computeIfAbsent(each.topic(), t -> authorizer.isAllowed(TaskOperationRequest.readTask(t), effective))) {
                continue;
            }
            boolean shown = valueTopics.computeIfAbsent(each.topic(), t -> authorizer.isAllowed(TaskOperationRequest.readValues(t), effective));
            tasks.add(task(each, shown));
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("tasks", tasks);
        body.put("next", hasMore ? page.getLast().id() : null);
        return OperatorResponse.ok(body);
    }

    /** {@code GET /topics/{topic}}, {@code /tasks/{id}}, or {@code /extensions/{view}}. */
    public OperatorResponse read(String kind, String name, @Nullable OperatorCaller caller) {
        OperatorCaller effective = effectiveCaller(caller);
        return switch (kind) {
            case "topics" -> {
                if (!authorizeRead(TaskOperationRequest.readTopic(name), effective, "read", Map.of())) {
                    yield forbidden();
                }
                yield engine.admin().topic(name).map(status -> {
                    Map<String, String> viewErrors = new LinkedHashMap<>();
                    Map<String, Object> body = topic(status, extensionStates(Set.of(name), viewErrors).getOrDefault(name, Map.of()),
                        Set.copyOf(engine.extensions()));
                    if (!viewErrors.isEmpty()) {
                        body.put("extensionErrors", viewErrors);
                    }
                    engine.effectiveSettings().stream().filter(settings -> settings.topic().equals(name)).findFirst()
                        .ifPresent(settings -> body.put("settings", settings(settings)));
                    return OperatorResponse.ok(body);
                }).orElseGet(OperatorApi::notFound);
            }
            case "tasks" -> {
                Optional<TaskView> found = number(name).flatMap(engine.admin()::find);
                @Nullable String taskTopic = found.map(TaskView::topic).orElse(null);
                if (!authorizeRead(TaskOperationRequest.readTask(taskTopic), effective, "read", Map.of("id", name))) {
                    yield forbidden();
                }
                if (found.isEmpty()) {
                    yield notFound();
                }
                TaskView view = found.get();
                boolean shown = authorizer.isAllowed(TaskOperationRequest.readValues(view.topic()), effective);
                yield OperatorResponse.ok(task(view, shown));
            }
            case "extensions" -> {
                if (!authorizeRead(TaskOperationRequest.readExtension(name), effective, "read", Map.of("view", name))) {
                    yield forbidden();
                }
                boolean shown = authorizer.isAllowed(TaskOperationRequest.readValues(null), effective);
                yield view(name).map(view -> {
                    Map<String, Object> body = view(view, true, shown);
                    return OperatorResponse.of(body.containsKey("error") ? INTERNAL_SERVER_ERROR : OK, body);
                }).orElseGet(OperatorApi::notFound);
            }
            default -> notFound();
        };
    }

    /**
     * {@code GET /topics/{topic}/dead-letters}, {@code /topics/{topic}/tasks}, {@code /topics/{topic}/finished},
     * {@code /tasks/{id}/flow}, or {@code /extensions/{view}/row?key=}: one row of a view in full.
     */
    public OperatorResponse readPart(String kind, String name, String part, Map<String, String> query,
                                     @Nullable OperatorCaller caller) {
        OperatorCaller effective = effectiveCaller(caller);
        if (kind.equals("extensions") && part.equals("row")) {
            return detail(name, blankToNull(query.get("key")), effective);
        }
        if (kind.equals("tasks") && part.equals("flow")) {
            Optional<TaskView> found = number(name).flatMap(engine.admin()::find);
            @Nullable String taskTopic = found.map(TaskView::topic).orElse(null);
            if (!authorizeRead(TaskOperationRequest.readTask(taskTopic), effective, "flow", Map.of("id", name))) {
                return forbidden();
            }
            if (found.isEmpty()) {
                return notFound();
            }
            Integer rawLimit;
            try {
                rawLimit = intValue(query.get("limit"), "limit");
            } catch (IllegalArgumentException e) {
                return badRequest(e.getMessage());
            }
            TaskView anchor = found.get();
            long rootId = anchor.rootId() != null ? anchor.rootId() : anchor.id();
            int size = rawLimit == null ? FLOW_PAGE : Math.clamp(rawLimit, 1, 500);
            List<TaskView> all = engine.admin().flow(anchor.id(), size + 1);
            boolean truncated = all.size() > size;
            List<TaskView> page = truncated ? all.subList(0, size) : all;
            Map<String, Boolean> readableTopics = new LinkedHashMap<>();
            Map<String, Boolean> valueTopics = new LinkedHashMap<>();
            List<Map<String, Object>> tasks = new ArrayList<>();
            for (TaskView each : page) {
                boolean allowed = readableTopics.computeIfAbsent(each.topic(),
                    t -> authorizer.isAllowed(TaskOperationRequest.readTask(t), effective));
                if (!allowed) {
                    continue;
                }
                boolean shown = valueTopics.computeIfAbsent(each.topic(),
                    t -> authorizer.isAllowed(TaskOperationRequest.readValues(t), effective));
                tasks.add(task(each, shown));
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("rootId", rootId);
            body.put("tasks", tasks);
            body.put("truncated", truncated);
            return OperatorResponse.ok(body);
        }
        if (!kind.equals("topics") || !Set.of("dead-letters", "tasks", "finished").contains(part)) {
            return notFound();
        }
        if (!authorizeRead(TaskOperationRequest.readTopic(name), effective, part, Map.of())) {
            return forbidden();
        }
        if (engine.admin().topic(name).isEmpty()) {
            return notFound();
        }
        Integer rawLimit;
        try {
            rawLimit = intValue(query.get("limit"), "limit");
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        int size = rawLimit == null ? DEFAULT_PAGE : Math.clamp(rawLimit, 1, 1_000);
        boolean shown = authorizer.isAllowed(TaskOperationRequest.readValues(name), effective);
        if (part.equals("finished")) {
            FinishedQuery filter;
            try {
                filter = finishedFilter(query.get("identifier"), query.get("reference"), query.get("group"), query.get("outcome"),
                    query.get("header"), query.get("createdFrom"), query.get("createdUntil"),
                    query.get("completedFrom"), query.get("completedUntil"), query.get("error"),
                    query.get("order"), query.get("cursor"));
            } catch (IllegalArgumentException | DateTimeParseException e) {
                return badRequest(e.getMessage());
            }
            List<TaskView> fetched = engine.admin().finished(name, filter, size + 1);
            boolean hasMore = fetched.size() > size;
            List<TaskView> page = hasMore ? fetched.subList(0, size) : fetched;
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("tasks", page.stream().map(view -> task(view, shown)).toList());
            body.put("order", filter.order().label());
            body.put("next", hasMore ? FinishedQuery.Cursor.of(page.getLast()).encode() : null);
            return OperatorResponse.ok(body);
        }
        Long after;
        try {
            after = longValue(query.get("after"), "after");
        } catch (IllegalArgumentException e) {
            return badRequest(e.getMessage());
        }
        TaskQuery filter;
        try {
            filter = filter(TaskQuery.ALL, query.get("identifier"), query.get("reference"), query.get("group"),
                part.equals("tasks") ? query.get("state") : null,
                query.get("header"), query.get("createdFrom"), query.get("createdUntil"),
                query.get("error"), query.get("failedFrom"), query.get("failedUntil"))
                .after(after == null ? 0 : after);
        } catch (IllegalArgumentException | DateTimeParseException e) {
            return badRequest(e.getMessage());
        }
        Map<String, Object> body = new LinkedHashMap<>();
        if (part.equals("tasks")) {
            List<TaskView> page = engine.admin().tasks(name, filter, size);
            body.put("tasks", page.stream().map(view -> task(view, shown)).toList());
            body.put("next", page.size() == size ? page.getLast().id() : null);
        } else {
            List<TaskView> page = engine.admin().deadLetters(name, filter, size);
            body.put("deadLetters", page.stream().map(view -> task(view, shown)).toList());
            body.put("next", page.size() == size ? page.getLast().id() : null);
        }
        return OperatorResponse.ok(body);
    }

    /** {@code POST /topics/{topic}/{action}}, {@code /tasks/{id}/{action}} or {@code /extensions/{view}/{action}}. */
    public OperatorResponse act(String kind, String name, String action, Map<String, Object> body,
                                @Nullable OperatorCaller caller) {
        OperatorCaller effective = effectiveCaller(caller);
        if (kind.equals("tasks")) {
            return taskAction(name, action, body, effective);
        }
        if (kind.equals("extensions")) {
            Map<String, String> params;
            try {
                params = params(body);
            } catch (IllegalArgumentException e) {
                return badRequest(e.getMessage());
            }
            return extensionAction(name, action, blankToNull(text(body, "key")), blankToNull(text(body, "topic")), params, effective);
        }
        if (!kind.equals("topics")) {
            return notFound();
        }
        TaskOperationRequest request = switch (action) {
            case "revive", "discard", "release", "run-now", "cancel" -> TaskOperationRequest.mutateTasks(name, action);
            case "pause", "resume", "purge" -> TaskOperationRequest.mutateTopic(name, action);
            default -> null;
        };
        if (request == null) {
            return notFound();
        }
        String ids = text(body, "ids");
        String outcome = text(body, "outcome");
        String before = text(body, "before");
        String error = text(body, "error");
        String failedFrom = text(body, "failedFrom");
        String failedUntil = text(body, "failedUntil");
        String all = text(body, "all");
        String identifier = text(body, "identifier");
        String group = text(body, "group");
        Map<String, Object> auditParams = topicActionParameters(action, ids, outcome, before, error, failedFrom, failedUntil, all, identifier, group);
        if (!authorizer.isAllowed(request, effective)) {
            emitAudit(new TaskAuditEvent(Instant.now(), effective.actor(), request.operation(), name, action, auditParams, false, "forbidden"));
            return forbidden();
        }
        if (engine.admin().topic(name).isEmpty()) {
            return notFound();
        }
        List<Long> taskIds;
        try {
            taskIds = ids == null || ids.isBlank() ? null
                : Arrays.stream(ids.split(",")).map(String::strip).map(Long::valueOf).toList();
        } catch (NumberFormatException e) {
            return badRequest("ids is a comma-separated list of task ids, such as \"12,13\"");
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", name);
        out.put("action", action);
        switch (action) {
            case "revive", "discard" -> {
                TaskQuery query;
                try {
                    query = deadLetterQuery(taskIds, error, failedFrom, failedUntil, all, identifier);
                } catch (IllegalArgumentException | DateTimeParseException e) {
                    return badRequest(e.getMessage());
                }
                out.put(action.equals("revive") ? "revived" : "discarded",
                    action.equals("revive") ? engine.admin().revive(name, query) : engine.admin().discard(name, query));
            }
            case "release", "run-now", "cancel" -> {
                String only = blankToNull(identifier);
                String ofGroup = blankToNull(group);
                if (taskIds == null && only == null && ofGroup == null && !"true".equalsIgnoreCase(all)) {
                    String which = switch (action) {
                        case "release" -> "suspended";
                        case "run-now" -> "delayed or retrying";
                        default -> "unfinished";
                    };
                    return badRequest("Name the " + which + " tasks: \"ids\", \"identifier\" or \"group\", or \"all\": \"true\" for every one");
                }
                TaskQuery query = (taskIds == null ? TaskQuery.ALL : TaskQuery.ids(taskIds)).withIdentifier(only).withGroup(ofGroup);
                switch (action) {
                    case "release" -> out.put("released", engine.admin().release(name, query));
                    case "run-now" -> out.put("madeReady", engine.admin().runNow(name, query));
                    default -> {
                        // The tasks waiting are taken out of the queue; those running are asked to stop.
                        out.put("cancelled", engine.admin().cancel(name, query));
                        out.put("cancelling", engine.admin().cancelRunning(name, query));
                    }
                }
            }
            case "pause" -> out.put("paused", engine.admin().pause(name));
            case "resume" -> out.put("resumed", engine.admin().resume(name));
            case "purge" -> {
                if (outcome == null || before == null) {
                    return badRequest("purge needs an outcome (succeeded, filtered, failed, redundant, cancelled or expired) and a time to purge before");
                }
                Outcome purged;
                Instant until;
                try {
                    purged = Outcome.valueOf(outcome.toUpperCase(Locale.ROOT));
                    until = Instant.parse(before);
                } catch (RuntimeException e) {
                    return badRequest(e.getMessage());
                }
                out.put("purged", engine.admin().purge(name, purged, until));
            }
            default -> throw new AssertionError("Unhandled action: " + action);
        }
        emitAudit(new TaskAuditEvent(Instant.now(), effective.actor(), request.operation(), name, action, auditParams, true, Map.copyOf(out)));
        return OperatorResponse.ok(out);
    }

    /**
     * {@code POST /tasks/{id}/revive-with-payload} ({@code {"payload": "...", "payloadType": "..."}},
     * the type kept when left out) or {@code /tasks/{id}/replay} ({@code {}}): one task's
     * mutations, authorized as {@link TaskOperation#MUTATE_TASKS} on its topic. Editing a payload
     * also takes {@link TaskOperation#READ_VALUES}: a caller who can't see payloads can't rewrite
     * one. The audit record never holds a payload: it says one was edited, with the SHA-256 and
     * length of the old and the new.
     */
    private OperatorResponse taskAction(String idText, String action, Map<String, Object> body, OperatorCaller caller) {
        if (!action.equals("revive-with-payload") && !action.equals("replay")) {
            return notFound();
        }
        Optional<TaskView> found = number(idText).flatMap(engine.admin()::find);
        @Nullable String topic = found.map(TaskView::topic).orElse(null);
        TaskOperationRequest request = topic == null
            ? TaskOperationRequest.of(TaskOperation.MUTATE_TASKS).withAction(action)
            : TaskOperationRequest.mutateTasks(topic, action);
        Map<String, Object> auditParams = new LinkedHashMap<>();
        auditParams.put("id", idText);
        boolean edit = action.equals("revive-with-payload");
        Object payload = body.get("payload");
        boolean newType = body.containsKey("payloadType");
        Object payloadType = body.get("payloadType");
        if (edit) {
            auditParams.put("payloadEdited", true);
            found.map(TaskView::payload).ifPresent(old -> {
                auditParams.put("previousPayloadSha256", sha256(old));
                auditParams.put("previousPayloadLength", old.length());
            });
            if (payload instanceof String text) {
                auditParams.put("payloadSha256", sha256(text));
                auditParams.put("payloadLength", text.length());
            }
            if (newType) {
                auditParams.put("payloadTypeChanged", true);
                if (payloadType != null) {
                    auditParams.put("payloadType", String.valueOf(payloadType));
                }
            }
        }
        boolean allowed = authorizer.isAllowed(request, caller)
            && (!edit || authorizer.isAllowed(TaskOperationRequest.readValues(topic), caller));
        if (!allowed) {
            emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_TASKS, topic, action, auditParams, false, "forbidden"));
            return forbidden();
        }
        if (found.isEmpty()) {
            return notFound();
        }
        TaskView task = found.get();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", task.topic());
        out.put("action", action);
        out.put("id", task.id());
        try {
            if (edit) {
                if (!(payload instanceof String text)) {
                    return badRequest("payload is the new payload's text, as the store keeps it: a JSON string");
                }
                if (payloadType != null && !(payloadType instanceof String)) {
                    return badRequest("payloadType is a string, or null for none");
                }
                boolean revived = newType
                    ? engine.admin().reviveWithPayload(task.topic(), task.id(), text, (String) payloadType)
                    : engine.admin().reviveWithPayload(task.topic(), task.id(), text);
                if (!revived) {
                    Map<String, Object> failure = error("Task " + task.id() + " is not a dead letter of " + task.topic());
                    emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_TASKS, task.topic(), action, auditParams,
                        true, failure));
                    return OperatorResponse.of(CONFLICT, failure);
                }
                out.put("revived", true);
            } else {
                out.put("replayed", engine.admin().replay(task.id()));
            }
        } catch (IllegalArgumentException e) {
            // The message may quote the new payload: the caller sent it, the audit record doesn't keep it.
            emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_TASKS, task.topic(), action, auditParams,
                true, error(edit ? "the payload was refused" : "refused")));
            return badRequest(e.getMessage());
        } catch (IllegalStateException e) {
            Map<String, Object> failure = error(e.getMessage());
            emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_TASKS, task.topic(), action, auditParams, true, failure));
            return OperatorResponse.of(CONFLICT, failure);
        }
        emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_TASKS, task.topic(), action, auditParams, true,
            Map.copyOf(out)));
        return OperatorResponse.ok(out);
    }

    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every Java platform has SHA-256", e);
        }
    }

    /** {@code DELETE /topics/{topic}}: deletes a topic no longer used, with its history (409 while it has unfinished tasks). */
    public OperatorResponse delete(String kind, String name, @Nullable OperatorCaller caller) {
        OperatorCaller effective = effectiveCaller(caller);
        if (!kind.equals("topics")) {
            return notFound();
        }
        TaskOperationRequest request = TaskOperationRequest.mutateTopic(name, "delete");
        if (!authorizer.isAllowed(request, effective)) {
            emitAudit(new TaskAuditEvent(Instant.now(), effective.actor(), TaskOperation.MUTATE_TOPIC, name, "delete", Map.of(), false, "forbidden"));
            return forbidden();
        }
        if (engine.admin().topic(name).isEmpty()) {
            return notFound();
        }
        try {
            Map<String, Object> body = Map.of("topic", name, "deletedTasks", engine.admin().deleteTopic(name));
            emitAudit(new TaskAuditEvent(Instant.now(), effective.actor(), TaskOperation.MUTATE_TOPIC, name, "delete", Map.of(), true, body));
            return OperatorResponse.ok(body);
        } catch (IllegalStateException e) {
            Map<String, Object> failure = error(e.getMessage());
            emitAudit(new TaskAuditEvent(Instant.now(), effective.actor(), TaskOperation.MUTATE_TOPIC, name, "delete", Map.of(), true, failure));
            return OperatorResponse.of(CONFLICT, failure);
        }
    }

    private OperatorResponse extensionAction(String viewName, String action, @Nullable String key, @Nullable String topic,
                                             Map<String, String> params, OperatorCaller caller) {
        TaskOperationRequest request = TaskOperationRequest.mutateExtension(viewName, action, topic);
        Map<String, Object> auditParams = new LinkedHashMap<>();
        auditParams.put("view", viewName);
        if (topic != null) {
            auditParams.put("topic", topic);
        }
        if (key != null) {
            auditParams.put("key", key);
        }
        if (!params.isEmpty()) {
            auditParams.put("paramKeys", List.copyOf(params.keySet()));
        }
        if (!authorizer.isAllowed(request, caller)) {
            emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_EXTENSION, topic, action, auditParams, false, "forbidden"));
            return forbidden();
        }
        Optional<OperatorView> found = view(viewName);
        if (found.isEmpty()) {
            return notFound();
        }
        OperatorView view = found.get();
        if ((key == null) == (topic == null)) {
            return badRequest("Name what to " + action + ": a row's \"key\", or a \"topic\"");
        }
        Optional<OperatorView.Action> performed;
        boolean offered;
        try {
            performed = view.actions().stream().filter(each -> each.name().equals(action)).findFirst();
            if (performed.isEmpty()) {
                return notFound();
            }
            if (topic != null) {
                OperatorView.TopicState state = engine.admin().topic(topic).isPresent() ? view.topics(Set.of(topic)).get(topic) : null;
                offered = state != null && state.actions().contains(action);
            } else {
                // A row's page may name it otherwise than the table, or show one the table leaves out.
                String row = Objects.requireNonNull(key);
                offered = view.rows().stream().anyMatch(each -> each.key().equals(row) && each.actions().contains(action))
                    || (view.hasDetail() && view.detail(row).map(detail -> detail.actions().contains(action)).orElse(false));
            }
            worked(view);
        } catch (RuntimeException e) {
            return OperatorResponse.of(INTERNAL_SERVER_ERROR, error(failed(view, "what it offers", e)));
        }
        if (!offered) {
            return notFound();
        }
        OperatorView.Action chosen = performed.get();
        Map<String, String> validated = new LinkedHashMap<>();
        Set<String> allowedParamNames = new LinkedHashSet<>();
        for (OperatorView.Parameter spec : chosen.parameters()) {
            allowedParamNames.add(spec.name());
            String value = params.get(spec.name());
            if (spec.required() && (value == null || value.isBlank())) {
                return badRequest("Missing required parameter '" + spec.name() + "'");
            }
            if (value != null && !value.isBlank()) {
                if (!spec.options().isEmpty() && !spec.options().contains(value)) {
                    return badRequest("Invalid value for '" + spec.name() + "': expected one of " + spec.options());
                }
                validated.put(spec.name(), value);
            }
        }
        for (String given : params.keySet()) {
            if (!allowedParamNames.contains(given)) {
                return badRequest("Unknown parameter '" + given + "' for action '" + action + "'");
            }
        }
        String target = topic != null ? topic : Objects.requireNonNull(key);
        try {
            chosen.execute(target, Map.copyOf(validated));
        } catch (Exception e) {
            Map<String, Object> failure = error(e.getMessage());
            emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_EXTENSION, topic, action, auditParams, true, failure));
            return OperatorResponse.of(CONFLICT, failure);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("view", viewName);
        out.put("action", action);
        out.put(topic != null ? "topic" : "key", target);
        emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), TaskOperation.MUTATE_EXTENSION, topic, action, auditParams, true, Map.copyOf(out)));
        return OperatorResponse.ok(out);
    }

    private Optional<OperatorView> view(String name) {
        return engine.operatorViews().stream().filter(view -> view.name().equals(name)).findFirst();
    }

    /**
     * A view: what it is, and with its rows, their values; values of {@linkplain OperatorView.Column#payload payload}
     * columns hidden unless {@code shown}.
     */
    private Map<String, Object> view(OperatorView view, boolean withRows, boolean shown) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", view.name());
        try {
            body.put("title", view.title());
            body.put("note", view.note());
            List<OperatorView.Column> columns = view.columns();
            body.put("columns", columns.stream().map(OperatorApi::column).toList());
            body.put("actions", view.actions().stream().map(OperatorApi::action).toList());
            body.put("detail", view.hasDetail());
            if (withRows) {
                Set<String> hidden = shown ? Set.of() : hiddenKeys(columns);
                body.put("rows", view.rows().stream().map(row -> row(row, hidden)).toList());
            }
            worked(view);
        } catch (RuntimeException e) {
            Map<String, Object> failed = new LinkedHashMap<>();
            failed.put("name", view.name());
            failed.put("title", body.getOrDefault("title", view.name()));
            failed.put("error", failed(view, withRows ? "its rows" : "what it is", e));
            return failed;
        }
        return body;
    }

    /** {@code GET /extensions/{view}/row?key=}: the row in full, with the tables under it, or 404. */
    private OperatorResponse detail(String viewName, @Nullable String key, OperatorCaller caller) {
        if (!authorizeRead(TaskOperationRequest.readExtension(viewName), caller, "read", Map.of("view", viewName))) {
            return forbidden();
        }
        Optional<OperatorView> found = view(viewName);
        if (found.isEmpty()) {
            return notFound();
        }
        if (key == null) {
            return badRequest("Name the row with \"key\"");
        }
        OperatorView view = found.get();
        boolean shown = authorizer.isAllowed(TaskOperationRequest.readValues(null), caller);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", view.name());
        body.put("key", key);
        try {
            Optional<OperatorView.Detail> detail = view.detail(key);
            if (detail.isEmpty()) {
                worked(view);
                return notFound();
            }
            OperatorView.Detail row = detail.get();
            body.put("title", row.title());
            body.put("fields", row.fields().stream().map(OperatorApi::column).toList());
            body.put("values", values(row.values(), shown ? Set.of() : hiddenKeys(row.fields())));
            body.put("actions", List.copyOf(row.actions()));
            body.put("tables", row.tables().stream().map(table -> {
                Map<String, Object> each = new LinkedHashMap<>();
                each.put("name", table.name());
                each.put("title", table.title());
                each.put("note", table.note());
                each.put("columns", table.columns().stream().map(OperatorApi::column).toList());
                Set<String> hidden = shown ? Set.of() : hiddenKeys(table.columns());
                each.put("rows", table.rows().stream().map(tableRow -> row(tableRow, hidden)).toList());
                return each;
            }).toList());
            body.put("view", view(view, false, false));
            worked(view);
            return OperatorResponse.ok(body);
        } catch (RuntimeException e) {
            body.put("error", failed(view, "row " + key, e));
            return OperatorResponse.of(INTERNAL_SERVER_ERROR, body);
        }
    }

    private static Map<String, Object> column(OperatorView.Column column) {
        Map<String, Object> each = new LinkedHashMap<>();
        each.put("key", column.key());
        each.put("label", column.label());
        each.put("kind", column.kind().name().toLowerCase(Locale.ROOT));
        if (column.showsPayload()) {
            each.put("payload", true);
        }
        return each;
    }

    private static Set<String> hiddenKeys(List<OperatorView.Column> columns) {
        return columns.stream().filter(OperatorView.Column::showsPayload).map(OperatorView.Column::key).collect(Collectors.toSet());
    }

    private static Map<String, Object> row(OperatorView.Row row, Set<String> hidden) {
        Map<String, Object> each = new LinkedHashMap<>();
        each.put("key", row.key());
        each.put("values", values(row.values(), hidden));
        each.put("actions", List.copyOf(row.actions()));
        return each;
    }

    private static Map<String, @Nullable Object> values(Map<String, Object> values, Set<String> hidden) {
        Map<String, @Nullable Object> json = new LinkedHashMap<>();
        values.forEach((key, value) -> json.put(key, hidden.contains(key) ? HIDDEN : jsonValue(value)));
        return json;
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
                view.actions().forEach(action -> actions.put(action.name(), action));
                worked(view);
            } catch (RuntimeException e) {
                errors.put(view.name(), failed(view, "what it says about the topics", e));
                continue;
            }
            said.forEach((topic, state) -> {
                if (state == null || !topics.contains(topic)) {
                    return;
                }
                Map<String, Object> each = new LinkedHashMap<>();
                each.put("status", state.status());
                each.put("actions", state.actions().stream().map(actions::get).filter(Objects::nonNull).map(OperatorApi::action).toList());
                states.computeIfAbsent(topic, ignored -> new LinkedHashMap<>()).put(view.name(), each);
            });
        }
        return states;
    }

    private String failed(OperatorView view, String what, RuntimeException e) {
        if (failingViews.add(view.name())) {
            LOGGER.warn("The {} view could not show {}; the rest of the response is shown without it", view.name(), what, e);
        } else {
            LOGGER.debug("The {} view could not show {}", view.name(), what, e);
        }
        return e.getMessage() == null ? e.getClass().getSimpleName() : e.getClass().getSimpleName() + ": " + e.getMessage();
    }

    private void worked(OperatorView view) {
        failingViews.remove(view.name());
    }

    private boolean authorizeRead(TaskOperationRequest request, OperatorCaller caller, String action, Map<String, Object> parameters) {
        if (authorizer.isAllowed(request, caller)) {
            return true;
        }
        emitAudit(new TaskAuditEvent(Instant.now(), caller.actor(), request.operation(), request.topic(), action, parameters, false, "forbidden"));
        return false;
    }

    private boolean canMutate(OperatorCaller caller) {
        return authorizer.isAllowed(TaskOperationRequest.of(TaskOperation.MUTATE_TASKS), caller)
            || authorizer.isAllowed(TaskOperationRequest.of(TaskOperation.MUTATE_TOPIC), caller)
            || authorizer.isAllowed(TaskOperationRequest.of(TaskOperation.MUTATE_EXTENSION), caller);
    }

    private void emitAudit(TaskAuditEvent event) {
        String actorLabel = event.actor() == null ? "anonymous" : event.actor();
        String target = auditTarget(event);
        if (event.operation().isMutating()) {
            if (event.allowed()) {
                LOGGER.info("Operator action: actor={}, operation={}, action={}, target={}, outcome={}",
                    actorLabel, event.operation(), event.action(), target, event.outcome());
            } else {
                LOGGER.info("Operator action denied: actor={}, operation={}, action={}, target={}",
                    actorLabel, event.operation(), event.action(), target);
            }
        } else if (!event.allowed()) {
            LOGGER.info("Operator read denied: actor={}, operation={}, action={}, target={}",
                actorLabel, event.operation(), event.action(), target);
        }
        for (TaskAuditListener listener : auditListeners) {
            try {
                listener.onEvent(event);
            } catch (RuntimeException e) {
                LOGGER.warn("TaskAuditListener {} failed handling {} ({}): {}",
                    listener.getClass().getName(), event.operation(), event.action(), e.getMessage(), e);
            }
        }
    }

    private static String auditTarget(TaskAuditEvent event) {
        Object view = event.parameters().get("view");
        if (view != null && event.topic() != null) {
            return view + "/" + event.topic();
        }
        if (event.topic() != null) {
            return event.topic();
        }
        if (view != null) {
            Object key = event.parameters().get("key");
            return key != null ? view + "/" + key : String.valueOf(view);
        }
        Object id = event.parameters().get("id");
        return id != null ? "task#" + id : "-";
    }

    private static Map<String, Object> topicActionParameters(String action, @Nullable String ids, @Nullable String outcome,
                                                             @Nullable String before, @Nullable String error, @Nullable String failedFrom,
                                                             @Nullable String failedUntil, @Nullable String all, @Nullable String identifier,
                                                             @Nullable String group) {
        Map<String, Object> params = new LinkedHashMap<>();
        switch (action) {
            case "revive", "discard" -> {
                putIfPresent(params, "ids", ids);
                putIfPresent(params, "identifier", identifier);
                putIfPresent(params, "error", error);
                putIfPresent(params, "failedFrom", failedFrom);
                putIfPresent(params, "failedUntil", failedUntil);
                putIfPresent(params, "all", all);
            }
            case "release", "run-now", "cancel" -> {
                putIfPresent(params, "ids", ids);
                putIfPresent(params, "identifier", identifier);
                putIfPresent(params, "group", group);
                putIfPresent(params, "all", all);
            }
            case "purge" -> {
                putIfPresent(params, "outcome", outcome);
                putIfPresent(params, "before", before);
            }
            default -> { }
        }
        return params;
    }

    private static void putIfPresent(Map<String, Object> target, String key, @Nullable String value) {
        String clean = blankToNull(value);
        if (clean != null) {
            target.put(key, clean);
        }
    }

    private static OperatorCaller effectiveCaller(@Nullable OperatorCaller caller) {
        return caller == null ? OperatorCaller.ANONYMOUS : caller;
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
            throw new IllegalArgumentException(
                "Name the dead letters: \"ids\", or \"identifier\", \"error\", \"failedFrom\" and \"failedUntil\", or \"all\": \"true\" for every one");
        }
        return TaskQuery.ALL.withIdentifier(only).withError(err)
            .failedBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()));
    }

    private static TaskQuery filter(TaskQuery query, @Nullable String identifier, @Nullable String reference, @Nullable String group,
                                    @Nullable String state,
                                    @Nullable String header, @Nullable String createdFrom, @Nullable String createdUntil,
                                    @Nullable String error, @Nullable String failedFrom, @Nullable String failedUntil) {
        String from = blankToNull(createdFrom), until = blankToNull(createdUntil), states = blankToNull(state), pair = blankToNull(header);
        String fFrom = blankToNull(failedFrom), fUntil = blankToNull(failedUntil);
        TaskQuery narrowed = query.withIdentifier(blankToNull(identifier)).withReference(blankToNull(reference)).withGroup(blankToNull(group))
            .withError(blankToNull(error))
            .createdBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()))
            .failedBetween(fFrom == null ? null : Instant.parse(fFrom.strip()), fUntil == null ? null : Instant.parse(fUntil.strip()));
        if (states != null) {
            narrowed = narrowed.inStates(Arrays.stream(states.split(",")).map(String::strip).filter(each -> !each.isEmpty()).map(QueueState::of).toList());
        }
        if (pair != null) {
            int equals = pair.indexOf('=');
            if (equals < 1) {
                throw new IllegalArgumentException("header is name=value, such as \"tenant=north\"");
            }
            narrowed = narrowed.withHeader(pair.substring(0, equals).strip(), pair.substring(equals + 1));
        }
        return narrowed;
    }

    private static FinishedQuery finishedFilter(@Nullable String identifier, @Nullable String reference, @Nullable String group,
                                                @Nullable String outcome,
                                                @Nullable String header, @Nullable String createdFrom, @Nullable String createdUntil,
                                                @Nullable String completedFrom, @Nullable String completedUntil, @Nullable String error,
                                                @Nullable String order, @Nullable String cursor) {
        String from = blankToNull(createdFrom), until = blankToNull(createdUntil);
        String cFrom = blankToNull(completedFrom), cUntil = blankToNull(completedUntil);
        String outcomes = blankToNull(outcome), pair = blankToNull(header);
        String orderText = blankToNull(order), cursorText = blankToNull(cursor);
        FinishedQuery narrowed = FinishedQuery.ALL
            .ordered(orderText == null ? FinishedQuery.Order.NEWEST_FIRST : FinishedQuery.Order.of(orderText))
            .after(cursorText == null ? null : FinishedQuery.Cursor.decode(cursorText))
            .withIdentifier(blankToNull(identifier))
            .withReference(blankToNull(reference))
            .withGroup(blankToNull(group))
            .withError(blankToNull(error))
            .createdBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()))
            .completedBetween(cFrom == null ? null : Instant.parse(cFrom.strip()), cUntil == null ? null : Instant.parse(cUntil.strip()));
        if (outcomes != null) {
            narrowed = narrowed.inOutcomes(Arrays.stream(outcomes.split(",")).map(String::strip).filter(each -> !each.isEmpty())
                .map(Outcome::of).toList());
        }
        if (pair != null) {
            int equals = pair.indexOf('=');
            if (equals < 1) {
                throw new IllegalArgumentException("header is name=value, such as \"tenant=north\"");
            }
            narrowed = narrowed.withHeader(pair.substring(0, equals).strip(), pair.substring(equals + 1));
        }
        return narrowed;
    }

    private Map<String, Object> node() {
        EngineHealth health = engine.health();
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

    /**
     * A topic as the overview and the topic page show it. Its owner is the extension that
     * registered it on this node, one of the installed extensions' names, such as {@code feeds}
     * for a feed's poll topic: its tasks are that extension's machinery, which the dashboard shows
     * on the extension's own page.
     */
    private static Map<String, Object> topic(TopicStatus status, Map<String, Object> extensions, Set<String> owners) {
        Map<String, Object> topic = new LinkedHashMap<>();
        topic.put("name", status.name());
        topic.put("module", status.module());
        topic.put("owner", status.module() != null && owners.contains(status.module()) ? status.module() : null);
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
        settings.settings().forEach((key, setting) -> values.put(key, setting(setting)));
        return values;
    }

    private static Map<String, Object> setting(EffectiveSettings.Setting setting) {
        return Map.of("value", setting.value(), "source", setting.source().name().toLowerCase(Locale.ROOT).replace('_', '-'));
    }

    private static Map<String, Object> task(TaskView view, boolean shown) {
        Map<String, Object> task = new LinkedHashMap<>();
        task.put("id", view.id());
        task.put("topic", view.topic());
        task.put("identifier", view.identifier());
        task.put("state", view.state());
        task.put("finished", view.finished());
        task.put("attempt", view.attempt());
        task.put("runAt", text(view.runAt()));
        task.put("expiresAt", text(view.expiresAt()));
        task.put("priority", view.priority());
        task.put("node", view.nodeId());
        task.put("reference", view.reference());
        task.put("group", view.group());
        task.put("parentId", view.parentId());
        task.put("rootId", view.rootId());
        task.put("payloadType", view.payloadType());
        task.put("payload", shown || view.payload() == null ? view.payload() : HIDDEN);
        task.put("output", shown || view.output() == null ? view.output() : HIDDEN);
        task.put("error", view.error() == null ? null : shown ? StoredError.parse(view.error()) : StoredError.typeOnly(view.error(), HIDDEN));
        task.put("previousOutcome", view.previousOutcome() == null ? null : view.previousOutcome().label());
        task.put("failures", view.failures());
        task.put("firstFailedAt", text(view.firstFailedAt()));
        task.put("createdAt", text(view.createdAt()));
        task.put("completedAt", text(view.completedAt()));
        TaskProgress progress = view.progress();
        if (progress == null) {
            task.put("progress", null);
        } else {
            Map<String, Object> reported = new LinkedHashMap<>();
            reported.put("fraction", progress.fraction());
            reported.put("message", shown || progress.message() == null ? progress.message() : HIDDEN);
            reported.put("reportedAt", text(progress.reportedAt()));
            task.put("progress", reported);
        }
        task.put("cancelRequestedAt", text(view.cancelRequestedAt()));
        Map<String, String> headers = new TreeMap<>();
        view.headers().forEach((name, value) -> headers.put(name, shown ? value : HIDDEN));
        task.put("headers", headers);
        return task;
    }

    /**
     * An extension action's parameters: a JSON object of strings, or that object as text, as the
     * Actuator endpoint passes it, whose bodies hold only strings.
     */
    private static Map<String, String> params(Map<String, Object> body) {
        Object raw = body.get("params");
        if (raw == null) {
            return Map.of();
        }
        if (raw instanceof String text) {
            try {
                return StoredError.strings(text);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("params must be a JSON object of string values", e);
            }
        }
        if (!(raw instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("params must be a JSON object of string values");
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
        if (value instanceof Collection<?> values) {
            return values.stream().map(OperatorApi::jsonValue).toList();
        }
        return value == null || value instanceof String || value instanceof Number || value instanceof Boolean ? value : value.toString();
    }

    private static @Nullable String blankToNull(@Nullable String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static Optional<Long> number(String text) {
        try {
            return Optional.of(Long.parseLong(text));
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
            throw new IllegalArgumentException(name + " is a whole number");
        }
    }

    private static @Nullable Integer intValue(@Nullable String value, String name) {
        Long n = longValue(value, name);
        if (n != null && (n > Integer.MAX_VALUE || n < Integer.MIN_VALUE)) {
            throw new IllegalArgumentException(name + " is too large");
        }
        return n == null ? null : n.intValue();
    }

    private static OperatorResponse forbidden() {
        return OperatorResponse.of(FORBIDDEN, error("Forbidden"));
    }

    private static OperatorResponse notFound() {
        return OperatorResponse.status(NOT_FOUND);
    }

    private static OperatorResponse badRequest(@Nullable String message) {
        return OperatorResponse.of(BAD_REQUEST, error(message));
    }

    private static Map<String, Object> error(@Nullable String message) {
        return Map.of("error", message == null ? "invalid request" : message);
    }
}
