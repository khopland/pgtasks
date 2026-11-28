package io.github.khopland.pgtasks.spring;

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
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import io.github.khopland.pgtasks.Outcome;
import io.github.khopland.pgtasks.admin.DeadLetterQuery;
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
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.Show;
import org.springframework.boot.actuate.endpoint.annotation.DeleteOperation;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse;
import org.springframework.boot.actuate.endpoint.web.annotation.WebEndpoint;

/**
 * {@code /actuator/tasks}: the topics, their settings and dead letters, with the operator's
 * changes. Everything here is also library API, on {@link TaskEngine#admin()}.
 *
 * <pre>
 * GET    /actuator/tasks                                   topics by module, this node and every node, and the extensions' views
 * GET    /actuator/tasks/topics/{topic}                    status, counts, settings and where each came from
 * GET    /actuator/tasks/topics/{topic}/dead-letters?after=&amp;limit=
 * GET    /actuator/tasks/topics/{topic}/tasks?after=&amp;limit=&amp;identifier=&amp;reference=&amp;state=ready,retrying&amp;header=tenant=north
 *                                                        &amp;createdFrom=&amp;createdUntil=   unfinished tasks, lowest id first
 * POST   /actuator/tasks/topics/{topic}/revive | discard   {"ids": "1,2"}; or {"error": "java.net.ConnectException",
 *                                                        "failedFrom": "...", "failedUntil": "..."}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/release            suspended tasks: {"ids": "1,2"}; or {"identifier": "order-7"}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/run-now            delayed and retrying tasks: {"ids": "1,2"}; or {"identifier": "order-7"}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/cancel             unfinished tasks but active ones: {"ids": "1,2"}; or {"identifier": "order-7"}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/pause              no node claims from it until it is resumed: {}
 * POST   /actuator/tasks/topics/{topic}/resume             every node claims from it again: {}
 * POST   /actuator/tasks/topics/{topic}/purge              {"outcome": "succeeded", "before": "2026-01-01T00:00:00Z"}
 * GET    /actuator/tasks/tasks/{id}                        a task
 * DELETE /actuator/tasks/topics/{topic}                     a topic no longer used, with its history
 * GET    /actuator/tasks/extensions/{view}                 an extension's view with its rows, and the actions it offers
 * POST   /actuator/tasks/extensions/{view}/{action}        an extension's action: {"key": "..."} on a row, or {"topic": "orders"}
 * </pre>
 *
 * Extensions add what they show and do through {@code OperatorView}s. The overview lists each
 * view without its rows, and each topic says what each view says about it, with the actions it
 * offers there ({@code "extensions": {"pause": {"status": "paused", "actions": [{"name": "resume",
 * "label": "Resume", "confirm": null}]}}}). An action runs only on a row or topic that offers it. A
 * view that fails shows its {@code "error"} in its place, and the rest of the response as usual.
 *
 * Request bodies are flat JSON objects of strings and numbers, as Actuator reads them,
 * so a list of ids is one comma-separated string.
 *
 * <p>Payloads, outputs and error messages often hold personal data, so they are shown only as
 * {@code management.endpoint.tasks.show-values} allows, like Boot's {@code env} endpoint:
 * {@code never} (the default), {@code when-authorized} (with {@code management.endpoint.tasks.roles})
 * or {@code always}. Hidden, they read {@value #HIDDEN}; an error keeps its exception type, so
 * operators can still tell failures apart and revive them by type.
 */
@WebEndpoint(id = "tasks")
public class TaskEndpoint {

    static final int CONFLICT = 409;
    private static final Logger LOGGER = LoggerFactory.getLogger(TaskEndpoint.class);
    static final String HIDDEN = "******";
    private static final int DEAD_LETTER_PAGE = 50;
    private static final int TASK_PAGE = 50;
    private final TaskEngine engine;
    private final Show show;
    private final Set<String> roles;
    /** The views whose last call failed: one that keeps failing is logged in full once, not on every request. */
    private final Set<String> failingViews = ConcurrentHashMap.newKeySet();

    /** Shows no payloads, outputs or error messages. */
    public TaskEndpoint(TaskEngine engine) {
        this(engine, Show.NEVER, Set.of());
    }

    /** @param roles the roles that may see values when {@code show} is {@code WHEN_AUTHORIZED} */
    public TaskEndpoint(TaskEngine engine, Show show, Set<String> roles) {
        this.engine = engine;
        this.show = show;
        this.roles = Set.copyOf(roles);
    }

    /** {@code GET /actuator/tasks}: the topics by module, the nodes, the extensions' views and settings. */
    @ReadOperation
    public Map<String, Object> overview() throws Exception {
        Map<String, Object> body = new LinkedHashMap<>();
        Map<String, List<String>> modules = new TreeMap<>();
        List<TopicStatus> statuses = engine.admin().topics();
        Map<String, String> viewErrors = new LinkedHashMap<>();
        Map<String, Map<String, Object>> states = extensionStates(
            statuses.stream().map(TopicStatus::name).collect(Collectors.toCollection(LinkedHashSet::new)), viewErrors);
        List<Map<String, Object>> topics = statuses.stream().map(status -> {
            modules.computeIfAbsent(status.module() == null ? "(other nodes)" : status.module(), ignored -> new ArrayList<>())
                .add(status.name());
            return topic(status, states.getOrDefault(status.name(), Map.of()));
        }).toList();
        body.put("modules", modules);
        body.put("topics", topics);
        body.put("node", node());
        body.put("nodes", engine.admin().nodes().stream().map(TaskEndpoint::node).toList());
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
            engine.engineSettings().forEach((key, setting) -> settings.put(key, setting(setting)));
            body.put("settings", settings);
        }
        return body;
    }

    /** {@code GET /actuator/tasks/topics/{topic}}, {@code tasks/{id}} and {@code extensions/{view}}. */
    @ReadOperation
    public WebEndpointResponse<Object> read(@Selector String kind, @Selector String name, @Nullable SecurityContext security) throws Exception {
        boolean shown = show.isShown(security == null ? SecurityContext.NONE : security, roles);
        return switch (kind) {
            case "topics" -> found(status(name).map(status -> {
                Map<String, String> viewErrors = new LinkedHashMap<>();
                Map<String, Object> body = topic(status, extensionStates(Set.of(name), viewErrors).getOrDefault(name, Map.of()));
                if (!viewErrors.isEmpty()) {
                    body.put("extensionErrors", viewErrors);
                }
                engine.effectiveSettings().stream().filter(settings -> settings.topic().equals(name)).findFirst()
                    .ifPresent(settings -> body.put("settings", settings(settings)));
                return body;
            }));
            case "tasks" -> found(number(name).flatMap(this::task).map(view -> task(view, shown)));
            case "extensions" -> view(name).map(view -> {
                Map<String, Object> body = view(view, true);
                return new WebEndpointResponse<Object>(body, body.containsKey("error") ? WebEndpointResponse.STATUS_INTERNAL_SERVER_ERROR
                    : WebEndpointResponse.STATUS_OK);
            }).orElseGet(TaskEndpoint::notFound);
            default -> notFound();
        };
    }

    /**
     * A topic's dead letters, or its unfinished tasks that match the parameters
     * ({@code state} a comma-separated list, {@code header} one {@code name=value}).
     */
    @ReadOperation
    public WebEndpointResponse<Object> readPart(@Selector String kind, @Selector String name, @Selector String part,
                                                @Nullable Long after, @Nullable Integer limit, @Nullable String identifier,
                                                @Nullable String reference, @Nullable String state, @Nullable String header,
                                                @Nullable String createdFrom, @Nullable String createdUntil,
                                                @Nullable SecurityContext security) throws Exception {
        boolean shown = show.isShown(security == null ? SecurityContext.NONE : security, roles);
        if (!kind.equals("topics") || !Set.of("dead-letters", "tasks").contains(part)) {
            return notFound();
        }
        if (status(name).isEmpty()) {
            return notFound();
        }
        if (part.equals("tasks")) {
            TaskQuery query;
            try {
                query = filter(TaskQuery.ALL, identifier, reference, state, header, createdFrom, createdUntil).after(after == null ? 0 : after);
            } catch (IllegalArgumentException | DateTimeParseException e) {
                return badRequest(e.getMessage());
            }
            int size = limit == null ? TASK_PAGE : Math.clamp(limit, 1, 1_000);
            List<TaskView> page = engine.admin().tasks(name, query, size);
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("tasks", page.stream().map(view -> task(view, shown)).toList());
            body.put("next", page.size() == size ? page.getLast().id() : null);
            return new WebEndpointResponse<>(body);
        }
        int size = limit == null ? DEAD_LETTER_PAGE : Math.clamp(limit, 1, 1_000);
        List<TaskView> page = engine.admin().deadLetters(name, after == null ? 0 : after, size);
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("deadLetters", page.stream().map(view -> task(view, shown)).toList());
        // The next page starts after the last id of a full one.
        body.put("next", page.size() == size ? page.getLast().id() : null);
        return new WebEndpointResponse<>(body);
    }

    /**
     * Topic actions: revive, discard, release, run-now, cancel, pause, resume, purge; and an
     * extension's actions, on one of its view's rows ({@code key}) or on a topic ({@code topic}).
     */
    @WriteOperation
    public WebEndpointResponse<Object> act(@Selector String kind, @Selector String name, @Selector String action,
                                           @Nullable String ids, @Nullable String outcome, @Nullable String before,
                                           @Nullable String error, @Nullable String failedFrom, @Nullable String failedUntil,
                                           @Nullable String all, @Nullable String identifier, @Nullable String key,
                                           @Nullable String topic) throws Exception {
        if (kind.equals("extensions")) {
            return extensionAction(name, action, blankToNull(key), blankToNull(topic));
        }
        if (!kind.equals("topics")) {
            return notFound();
        }
        if (status(name).isEmpty()) {
            return notFound();
        }
        List<Long> taskIds;
        try {
            taskIds = ids == null || ids.isBlank() ? null
                : Arrays.stream(ids.split(",")).map(String::strip).map(Long::valueOf).toList();
        } catch (NumberFormatException e) {
            return badRequest("ids is a comma-separated list of task ids, such as \"12,13\"");
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("topic", name);
        body.put("action", action);
        switch (action) {
            case "revive", "discard" -> {
                DeadLetterQuery query;
                try {
                    query = deadLetterQuery(taskIds, error, failedFrom, failedUntil, all);
                } catch (IllegalArgumentException | DateTimeParseException e) {
                    return badRequest(e.getMessage());
                }
                body.put(action.equals("revive") ? "revived" : "discarded",
                    action.equals("revive") ? engine.admin().revive(name, query) : engine.admin().discard(name, query));
            }
            case "release", "run-now", "cancel" -> {
                String only = blankToNull(identifier);
                if (taskIds == null && only == null && !"true".equalsIgnoreCase(all)) {
                    String which = switch (action) {
                        case "release" -> "suspended";
                        case "run-now" -> "delayed or retrying";
                        default -> "unfinished";
                    };
                    return badRequest("Name the " + which + " tasks: \"ids\", or \"identifier\", or \"all\": \"true\" for every one");
                }
                TaskQuery query = (taskIds == null ? TaskQuery.ALL : TaskQuery.ids(taskIds)).withIdentifier(only);
                switch (action) {
                    case "release" -> body.put("released", engine.admin().release(name, query));
                    case "run-now" -> body.put("madeReady", engine.admin().runNow(name, query));
                    default -> body.put("cancelled", engine.admin().cancel(name, query));
                }
            }
            case "pause" -> body.put("paused", engine.admin().pause(name));
            case "resume" -> body.put("resumed", engine.admin().resume(name));
            case "purge" -> {
                if (outcome == null || before == null) {
                    return badRequest("purge needs an outcome (succeeded, filtered, failed, redundant, recreated or cancelled) and a time to purge before");
                }
                Outcome purged;
                Instant until;
                try {
                    purged = Outcome.valueOf(outcome.toUpperCase(Locale.ROOT));
                    until = Instant.parse(before);
                } catch (RuntimeException e) {
                    return badRequest(e.getMessage());
                }
                body.put("purged", engine.admin().purge(name, purged, until));
            }
            default -> {
                return notFound();
            }
        }
        return new WebEndpointResponse<>(body);
    }

    /**
     * Runs an extension's action on a row of its view or on a topic, if that row or topic offers
     * it now: 404 for an unknown view, action, row or topic, or one that doesn't offer it, 400 for
     * neither or both of {@code key} and {@code topic}, and 409 with the message when it fails.
     */
    private WebEndpointResponse<Object> extensionAction(String viewName, String action, @Nullable String key, @Nullable String topic) {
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
                OperatorView.TopicState state = status(topic).isPresent() ? view.topics(Set.of(topic)).get(topic) : null;
                offered = state != null && state.actions().contains(action);
            } else {
                offered = view.rows().stream().anyMatch(row -> row.key().equals(key) && row.actions().contains(action));
            }
            worked(view);
        } catch (RuntimeException e) {
            return new WebEndpointResponse<>(error(failed(view, "what it offers", e)), WebEndpointResponse.STATUS_INTERNAL_SERVER_ERROR);
        }
        if (!offered) {
            return notFound();
        }
        String target = topic != null ? topic : Objects.requireNonNull(key);
        try {
            performed.get().perform().perform(target);
        } catch (Exception e) {
            return new WebEndpointResponse<>(error(e.getMessage()), CONFLICT);
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("view", viewName);
        body.put("action", action);
        body.put(topic != null ? "topic" : "key", target);
        return new WebEndpointResponse<>(body);
    }

    private Optional<OperatorView> view(String name) {
        return engine.operatorViews().stream().filter(view -> view.name().equals(name)).findFirst();
    }

    /**
     * A view as the endpoint shows it: what it is, its columns and actions, and its rows if asked
     * for. One that fails shows its name and the error instead.
     */
    private Map<String, Object> view(OperatorView view, boolean withRows) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", view.name());
        try {
            body.put("title", view.title());
            body.put("note", view.note());
            body.put("columns", view.columns().stream().map(column -> {
                Map<String, Object> each = new LinkedHashMap<>();
                each.put("key", column.key());
                each.put("label", column.label());
                each.put("kind", column.kind().name().toLowerCase(Locale.ROOT));
                return each;
            }).toList());
            body.put("actions", view.actions().stream().map(TaskEndpoint::action).toList());
            if (withRows) {
                body.put("rows", view.rows().stream().map(row -> {
                    Map<String, Object> each = new LinkedHashMap<>();
                    each.put("key", row.key());
                    Map<String, @Nullable Object> values = new LinkedHashMap<>();
                    row.values().forEach((column, value) -> values.put(column, json(value)));
                    each.put("values", values);
                    each.put("actions", List.copyOf(row.actions()));
                    return each;
                }).toList());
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

    private static Map<String, Object> action(OperatorView.Action action) {
        Map<String, Object> each = new LinkedHashMap<>();
        each.put("name", action.name());
        each.put("label", action.label());
        each.put("confirm", action.confirm());
        return each;
    }

    /**
     * What each view says about these topics, by topic name and then view name, each with the
     * actions it offers there; views that say nothing about a topic are left out. Each view is
     * asked once for them all. A view that fails is left out, with its error in {@code errors}.
     */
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
                each.put("actions", state.actions().stream().map(actions::get).filter(Objects::nonNull).map(TaskEndpoint::action).toList());
                states.computeIfAbsent(topic, ignored -> new LinkedHashMap<>()).put(view.name(), each);
            });
        }
        return states;
    }

    /** What a view's failure shows: its type and message. Logged in full the first time, until the view works again. */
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

    /** Text, numbers and booleans as they are; instants, durations and the rest as text. */
    private static @Nullable Object json(@Nullable Object value) {
        return value == null || value instanceof String || value instanceof Number || value instanceof Boolean ? value : value.toString();
    }

    /** Deletes a topic no longer used, with its history (409 while it has unfinished tasks). */
    @DeleteOperation
    public WebEndpointResponse<Object> delete(@Selector String kind, @Selector String name) throws Exception {
        if (!kind.equals("topics") || status(name).isEmpty()) {
            return notFound();
        }
        try {
            return new WebEndpointResponse<>(Map.of("topic", name, "deletedTasks", engine.admin().deleteTopic(name)));
        } catch (IllegalStateException e) {
            return new WebEndpointResponse<>(error(e.getMessage()), CONFLICT);
        }
    }

    /**
     * Ids, or a filter, or all of them, but only when asked for in so many words: one stray call
     * with an empty body would otherwise finish every dead letter of a topic.
     */
    private static DeadLetterQuery deadLetterQuery(@Nullable List<Long> taskIds, @Nullable String error, @Nullable String failedFrom,
                                                   @Nullable String failedUntil, @Nullable String all) {
        boolean filtered = error != null || failedFrom != null || failedUntil != null;
        if (taskIds != null) {
            return DeadLetterQuery.ids(taskIds);
        }
        if (!filtered && !"true".equalsIgnoreCase(all)) {
            throw new IllegalArgumentException("Name the dead letters: \"ids\", or \"error\", \"failedFrom\" and \"failedUntil\", or \"all\": \"true\" for every one");
        }
        return DeadLetterQuery.ALL.withError(error)
            .failedBetween(failedFrom == null ? null : Instant.parse(failedFrom), failedUntil == null ? null : Instant.parse(failedUntil));
    }

    /** The query narrowed by the request's parameters; blank ones are left out. */
    private static TaskQuery filter(TaskQuery query, @Nullable String identifier, @Nullable String reference, @Nullable String state,
                                    @Nullable String header, @Nullable String createdFrom, @Nullable String createdUntil) {
        String from = blankToNull(createdFrom), until = blankToNull(createdUntil), states = blankToNull(state), pair = blankToNull(header);
        TaskQuery narrowed = query.withIdentifier(blankToNull(identifier)).withReference(blankToNull(reference))
            .createdBetween(from == null ? null : Instant.parse(from.strip()), until == null ? null : Instant.parse(until.strip()));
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

    private static @Nullable String blankToNull(@Nullable String text) {
        return text == null || text.isBlank() ? null : text;
    }

    private Map<String, Object> node() throws Exception {
        var health = engine.health();
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("name", health.node());
        node.put("id", health.nodeId());
        node.put("running", health.running());
        node.put("leader", health.leader());
        // A node whose heartbeat is older than this has stopped, or lost the database.
        node.put("leaseTermSeconds", health.leaseTerm().toSeconds());
        node.put("processing", engine.processing().stream().sorted().toList());
        // Topics an extension's gate holds back here, such as an open circuit breaker or a rate limit.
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

    private Optional<TopicStatus> status(String name) {
        return engine.admin().topic(name);
    }

    private Optional<TaskView> task(long id) {
        return engine.admin().find(id);
    }

    /** @param extensions what each view says about the topic, by view name */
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
        task.put("priority", view.priority());
        task.put("node", view.nodeId());
        task.put("reference", view.reference());
        task.put("parentId", view.parentId());
        task.put("rootId", view.rootId());
        task.put("payloadType", view.payloadType());
        task.put("payload", shown || view.payload() == null ? view.payload() : HIDDEN);
        task.put("output", shown || view.output() == null ? view.output() : HIDDEN);
        task.put("error", view.error() == null ? null : shown ? StoredError.parse(view.error()) : StoredError.typeOnly(view.error(), HIDDEN));
        task.put("failures", view.failures());
        task.put("firstFailedAt", text(view.firstFailedAt()));
        task.put("createdAt", text(view.createdAt()));
        task.put("completedAt", text(view.completedAt()));
        Map<String, String> headers = new TreeMap<>();
        view.headers().forEach((name, value) -> headers.put(name, shown ? value : HIDDEN));
        task.put("headers", headers);
        return task;
    }

    private static @Nullable String text(@Nullable Instant instant) {
        return instant == null ? null : instant.toString();
    }

    private static Optional<Long> number(String text) {
        try {
            return Optional.of(Long.parseLong(text));
        } catch (NumberFormatException e) {
            return Optional.empty();
        }
    }

    private static WebEndpointResponse<Object> found(Optional<?> body) {
        return body.<WebEndpointResponse<Object>>map(WebEndpointResponse::new).orElseGet(TaskEndpoint::notFound);
    }

    private static WebEndpointResponse<Object> notFound() {
        return new WebEndpointResponse<>(WebEndpointResponse.STATUS_NOT_FOUND);
    }

    private static WebEndpointResponse<Object> badRequest(@Nullable String message) {
        return new WebEndpointResponse<>(error(message), WebEndpointResponse.STATUS_BAD_REQUEST);
    }

    private static Map<String, Object> error(@Nullable String message) {
        return Map.of("error", message == null ? "invalid request" : message);
    }
}
