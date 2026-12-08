package io.github.khopland.pgtasks.spring;

import java.security.Principal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import io.github.khopland.pgtasks.engine.TaskEngine;
import io.github.khopland.pgtasks.http.OperatorApi;
import io.github.khopland.pgtasks.http.OperatorCaller;
import io.github.khopland.pgtasks.http.OperatorResponse;
import io.github.khopland.pgtasks.http.TaskAuditListener;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.actuate.endpoint.SecurityContext;
import org.springframework.boot.actuate.endpoint.Show;
import org.springframework.boot.actuate.endpoint.annotation.DeleteOperation;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse;
import org.springframework.boot.actuate.endpoint.web.annotation.WebEndpoint;

/**
 * {@code /actuator/tasks}: Spring Boot Actuator adapter over {@link OperatorApi}. Everything here
 * is also library API on {@link TaskEngine#admin()} and served standalone by
 * {@link io.github.khopland.pgtasks.http.TaskHttpServer}.
 *
 * <pre>
 * GET    /actuator/tasks                                   topics by module, this node and every node, and the extensions' views
 * GET    /actuator/tasks/topics/{topic}                    status, counts, settings and where each came from
 * GET    /actuator/tasks/topics/{topic}/dead-letters?after=&amp;limit=
 * GET    /actuator/tasks/topics/{topic}/tasks?after=&amp;limit=&amp;identifier=&amp;reference=&amp;group=&amp;state=ready,retrying&amp;header=tenant=north
 *                                                        &amp;createdFrom=&amp;createdUntil=   unfinished tasks, lowest id first
 * GET    /actuator/tasks/topics/{topic}/finished?cursor=&amp;order=newest&amp;limit=&amp;identifier=&amp;reference=&amp;group=&amp;outcome=succeeded,failed
 *                                                        &amp;header=tenant=north&amp;createdFrom=&amp;createdUntil=
 *                                                        &amp;completedFrom=&amp;completedUntil=&amp;error=   finished tasks, newest first by default
 * POST   /actuator/tasks/topics/{topic}/revive | discard   {"ids": "1,2"}; or {"error": "java.net.ConnectException",
 *                                                        "failedFrom": "...", "failedUntil": "..."}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/release            suspended tasks: {"ids": "1,2"}; or {"identifier": "order-7"}; or {"group": "tenant-a"}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/run-now            delayed and retrying tasks: {"ids": "1,2"}; or {"identifier": "order-7"}; or {"group": "tenant-a"}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/cancel             unfinished tasks, and running ones asked to stop: {"ids": "1,2"}; or {"identifier": "order-7"};
 *                                                        or {"group": "tenant-a"}; or {"all": "true"}
 * POST   /actuator/tasks/topics/{topic}/pause              no node claims from it until it is resumed: {}
 * POST   /actuator/tasks/topics/{topic}/resume             every node claims from it again: {}
 * POST   /actuator/tasks/topics/{topic}/purge              {"outcome": "succeeded", "before": "2026-01-01T00:00:00Z"}
 * GET    /actuator/tasks/tasks?reference=&amp;identifier=&amp;before=&amp;limit=
 *                                                        tasks of every topic, finished or not, newest first
 * GET    /actuator/tasks/tasks/{id}                        a task
 * GET    /actuator/tasks/tasks/{id}/flow                   a task's workflow flow
 * POST   /actuator/tasks/tasks/{id}/revive-with-payload    a dead letter with an edited payload: {"payload": "...", "payloadType": "v2"}
 * POST   /actuator/tasks/tasks/{id}/replay                 the task pushed again as its child: {}
 * DELETE /actuator/tasks/topics/{topic}                    a topic no longer used, with its history
 * GET    /actuator/tasks/extensions/{view}                 an extension's view with its rows, and the actions it offers
 * POST   /actuator/tasks/extensions/{view}/{action}        an extension's action: {"key": "..."} on a row, or {"topic": "orders"},
 *                                                          with "params": "{\"cursor\": \"42\"}" if it takes any
 * </pre>
 *
 * An Actuator body holds only strings, so an action's parameters are a JSON object written as a
 * string.
 */
@WebEndpoint(id = "tasks")
public class TaskEndpoint {

    static final int FORBIDDEN = 403;
    static final String HIDDEN = OperatorApi.HIDDEN;

    private final OperatorApi api;

    /** Shows no payloads, outputs or error messages. */
    public TaskEndpoint(TaskEngine engine) {
        this(engine, Show.NEVER, Set.of());
    }

    /** @param roles the roles that may see values when {@code show} is {@code WHEN_AUTHORIZED} */
    public TaskEndpoint(TaskEngine engine, Show show, Set<String> roles) {
        this(engine, TaskOperationAuthorizer.defaults(show, roles, Set.of()), List.of());
    }

    /** Uses a custom {@link TaskOperationAuthorizer} with no audit listeners. */
    public TaskEndpoint(TaskEngine engine, TaskOperationAuthorizer authorizer) {
        this(engine, authorizer, List.of());
    }

    /** Uses the given {@link TaskOperationAuthorizer} and {@link TaskAuditListener}s. */
    public TaskEndpoint(TaskEngine engine, TaskOperationAuthorizer authorizer, List<TaskAuditListener> auditListeners) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(authorizer, "authorizer");
        Objects.requireNonNull(auditListeners, "auditListeners");
        this.api = OperatorApi.builder(engine)
            .authorizer(authorizer.toOperatorAuthorizer())
            .auditListeners(auditListeners)
            .build();
    }

    /** The underlying shared {@link OperatorApi}. */
    public OperatorApi api() {
        return api;
    }

    /** {@code GET /actuator/tasks}: the topics by module, the nodes, the extensions' views and settings. */
    public Map<String, Object> overview() {
        WebEndpointResponse<Object> response = overview(SecurityContext.NONE);
        if (response.getStatus() == FORBIDDEN) {
            throw new SecurityException("Forbidden");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> body = (Map<String, Object>) Objects.requireNonNull(response.getBody());
        return body;
    }

    /** {@code GET /actuator/tasks}: the topics by module, the nodes, the extensions' views and settings. */
    @ReadOperation
    public WebEndpointResponse<Object> overview(@Nullable SecurityContext security) {
        return toWebResponse(api.overview(caller(security)));
    }

    /** {@code GET /actuator/tasks/topics/{topic}}, {@code tasks/{id}} and {@code extensions/{view}}. */
    @ReadOperation
    public WebEndpointResponse<Object> read(@Selector String kind, @Selector String name, @Nullable SecurityContext security) {
        return toWebResponse(api.read(kind, name, caller(security)));
    }

    /**
     * {@code GET /actuator/tasks/tasks?reference=&identifier=}: the tasks of every topic with a
     * reference, an identifier or both, finished or not, highest id first; page with {@code before}.
     */
    @ReadOperation
    public WebEndpointResponse<Object> search(@Selector String kind, @Nullable String reference, @Nullable String identifier,
                                              @Nullable Long before, @Nullable Integer limit, @Nullable SecurityContext security) {
        Map<String, String> query = new LinkedHashMap<>();
        putIfNotNull(query, "reference", reference);
        putIfNotNull(query, "identifier", identifier);
        putIfNotNull(query, "before", before == null ? null : before.toString());
        putIfNotNull(query, "limit", limit == null ? null : limit.toString());
        return toWebResponse(api.search(kind, query, caller(security)));
    }

    /**
     * Programmatic form of {@link #readPart}: reads a topic's dead letters, unfinished tasks, or a
     * task's workflow flow using a query parameter map.
     */
    public WebEndpointResponse<Object> readPart(String kind, String name, String part,
                                                Map<String, String> query, @Nullable SecurityContext security) {
        return toWebResponse(api.readPart(kind, name, part, query, caller(security)));
    }

    /**
     * A topic's dead letters, its unfinished or finished tasks, a task's workflow flow
     * ({@code GET /actuator/tasks/tasks/{id}/flow}), or one row of an extension's view in full
     * ({@code GET /actuator/tasks/extensions/{view}/row?key=}), matching the query parameters
     * ({@code state} and {@code outcome} comma-separated lists, {@code header} one
     * {@code name=value}, {@code order} {@code newest} or {@code oldest}, {@code cursor} opaque
     * keyset token).
     */
    @ReadOperation
    public WebEndpointResponse<Object> readPart(@Selector String kind, @Selector String name, @Selector String part,
                                                @Nullable Long after, @Nullable Integer limit, @Nullable String identifier,
                                                @Nullable String reference, @Nullable String group, @Nullable String state, @Nullable String header,
                                                @Nullable String createdFrom, @Nullable String createdUntil,
                                                @Nullable String error, @Nullable String failedFrom, @Nullable String failedUntil,
                                                @Nullable String outcome, @Nullable String completedFrom, @Nullable String completedUntil,
                                                @Nullable String order, @Nullable String cursor, @Nullable String key,
                                                @Nullable SecurityContext security) {
        Map<String, String> query = new LinkedHashMap<>();
        putIfNotNull(query, "after", after == null ? null : after.toString());
        putIfNotNull(query, "limit", limit == null ? null : limit.toString());
        putIfNotNull(query, "identifier", identifier);
        putIfNotNull(query, "reference", reference);
        putIfNotNull(query, "group", group);
        putIfNotNull(query, "state", state);
        putIfNotNull(query, "header", header);
        putIfNotNull(query, "createdFrom", createdFrom);
        putIfNotNull(query, "createdUntil", createdUntil);
        putIfNotNull(query, "error", error);
        putIfNotNull(query, "failedFrom", failedFrom);
        putIfNotNull(query, "failedUntil", failedUntil);
        putIfNotNull(query, "outcome", outcome);
        putIfNotNull(query, "completedFrom", completedFrom);
        putIfNotNull(query, "completedUntil", completedUntil);
        putIfNotNull(query, "order", order);
        putIfNotNull(query, "cursor", cursor);
        putIfNotNull(query, "key", key);
        return readPart(kind, name, part, query, security);
    }

    /**
     * Programmatic form of {@link #act}: runs a topic or extension action using a body map.
     */
    public WebEndpointResponse<Object> act(String kind, String name, String action,
                                           Map<String, Object> body, @Nullable SecurityContext security) {
        return toWebResponse(api.act(kind, name, action, body, caller(security)));
    }

    /**
     * Topic actions: revive, discard, release, run-now, cancel, pause, resume, purge; one task's:
     * revive-with-payload ({@code payload}, and {@code payloadType} to change it) and replay; and
     * an extension's actions, on one of its view's rows ({@code key}) or on a topic
     * ({@code topic}), with {@code params} for an action that takes parameters: a JSON object of
     * strings, as a string, since an Actuator body holds only strings.
     */
    @WriteOperation
    public WebEndpointResponse<Object> act(@Selector String kind, @Selector String name, @Selector String action,
                                           @Nullable String ids, @Nullable String outcome, @Nullable String before,
                                           @Nullable String error, @Nullable String failedFrom, @Nullable String failedUntil,
                                           @Nullable String all, @Nullable String identifier, @Nullable String group, @Nullable String key,
                                           @Nullable String topic, @Nullable String params,
                                           @Nullable String payload, @Nullable String payloadType,
                                           @Nullable SecurityContext security) {
        Map<String, Object> body = new LinkedHashMap<>();
        putIfNotNull(body, "ids", ids);
        putIfNotNull(body, "outcome", outcome);
        putIfNotNull(body, "before", before);
        putIfNotNull(body, "error", error);
        putIfNotNull(body, "failedFrom", failedFrom);
        putIfNotNull(body, "failedUntil", failedUntil);
        putIfNotNull(body, "all", all);
        putIfNotNull(body, "identifier", identifier);
        putIfNotNull(body, "group", group);
        putIfNotNull(body, "key", key);
        putIfNotNull(body, "topic", topic);
        if (params != null) {
            body.put("params", params);
        }
        putIfNotNull(body, "payload", payload);
        putIfNotNull(body, "payloadType", payloadType);
        return act(kind, name, action, body, security);
    }

    /** Deletes a topic no longer used, with its history (409 while it has unfinished tasks). */
    public WebEndpointResponse<Object> delete(String kind, String name) {
        return delete(kind, name, SecurityContext.NONE);
    }

    /** Deletes a topic no longer used, with its history (409 while it has unfinished tasks). */
    @DeleteOperation
    public WebEndpointResponse<Object> delete(@Selector String kind, @Selector String name, @Nullable SecurityContext security) {
        return toWebResponse(api.delete(kind, name, caller(security)));
    }

    private static <V> void putIfNotNull(Map<String, V> map, String key, @Nullable V value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    private static OperatorCaller caller(@Nullable SecurityContext security) {
        if (security == null || security.equals(SecurityContext.NONE)) {
            return OperatorCaller.ANONYMOUS;
        }
        return new OperatorCaller() {
            @Override
            public @Nullable String actor() {
                Principal principal = security.getPrincipal();
                return principal == null ? null : principal.getName();
            }

            @Override
            public boolean isInRole(String role) {
                return security.isUserInRole(role);
            }
        };
    }

    private static WebEndpointResponse<Object> toWebResponse(OperatorResponse response) {
        Object body = response.body();
        return body == null
            ? new WebEndpointResponse<>(response.status())
            : new WebEndpointResponse<>(body, response.status());
    }
}
