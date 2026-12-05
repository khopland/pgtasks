package io.github.khopland.pgtasks.spring;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.pgtasks.http.OperatorApi;
import io.github.khopland.pgtasks.http.OperatorCaller;
import io.github.khopland.pgtasks.http.OperatorResponse;
import io.github.khopland.pgtasks.http.TaskHttpHandler;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.jspecify.annotations.Nullable;
import org.springframework.web.HttpRequestHandler;
import org.springframework.web.util.UriUtils;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * The tasks operator API at {@code <dashboard path>/api}, on the application's own port, for
 * {@code pgtasks.dashboard.api=dashboard}: when Actuator runs on a port the browser can't reach.
 * Delegates directly to {@link OperatorApi}, so every path, query parameter, authorization check,
 * and audit record matches {@code /actuator/tasks} and {@code pgtasks-http}.
 */
final class TaskDashboardApi implements HttpRequestHandler {

    private final String path;
    private final OperatorApi api;
    private final JsonMapper json;

    /** @param path the API's path, without the context path, such as {@code /pgtasks/api} */
    TaskDashboardApi(String path, OperatorApi api, JsonMapper json) {
        this.path = path;
        this.api = api;
        this.json = json;
    }

    @Override
    public void handleRequest(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String base = request.getContextPath() + path;
        String uri = request.getRequestURI();
        String rest = uri.startsWith(base) ? uri.substring(base.length()) : null;
        if (rest == null || !(rest.isEmpty() || rest.startsWith("/"))) {
            write(response, OperatorResponse.status(404));
            return;
        }
        List<String> parts = new ArrayList<>();
        for (String part : rest.split("/", -1)) {
            if (!part.isEmpty()) {
                parts.add(UriUtils.decode(part, StandardCharsets.UTF_8));
            }
        }
        response.setHeader("Cache-Control", "no-store");
        response.setHeader("X-Content-Type-Options", "nosniff");
        response.setHeader("X-Frame-Options", "DENY");
        response.setHeader("Referrer-Policy", "no-referrer");
        String method = request.getMethod();
        Map<String, String> query = query(request);
        Map<String, Object> body;
        try {
            body = method.equals("POST") ? body(request) : Map.of();
        } catch (UnsupportedMediaType e) {
            write(response, OperatorResponse.of(415, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "Content-Type must be application/json"))));
            return;
        } catch (PayloadTooLarge e) {
            write(response, OperatorResponse.of(413, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "request body too large"))));
            return;
        } catch (BadRequest e) {
            String message = Objects.requireNonNullElse(e.getMessage(), "invalid request");
            write(response, OperatorResponse.of(400, Map.of("error", message)));
            return;
        }
        write(response, api.dispatch(method, parts, query, body, caller(request)));
    }

    private static Map<String, String> query(HttpServletRequest request) {
        Map<String, String[]> raw = request.getParameterMap();
        if (raw.isEmpty()) {
            return Map.of();
        }
        Map<String, String> params = new LinkedHashMap<>();
        raw.forEach((key, values) -> {
            if (key != null && values != null && values.length > 0 && values[0] != null) {
                params.put(key, values[0]);
            }
        });
        return params;
    }

    private static OperatorCaller caller(HttpServletRequest request) {
        Principal principal = request.getUserPrincipal();
        if (principal == null) {
            return OperatorCaller.ANONYMOUS;
        }
        String actor = principal.getName();
        return new OperatorCaller() {
            @Override
            public @Nullable String actor() {
                return actor;
            }

            @Override
            public boolean isInRole(String role) {
                return request.isUserInRole(role);
            }
        };
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> body(HttpServletRequest request) throws IOException {
        if (!isJsonContentType(request.getContentType())) {
            throw new UnsupportedMediaType("Content-Type must be application/json");
        }
        long contentLength = request.getContentLengthLong();
        if (contentLength > TaskHttpHandler.DEFAULT_MAX_BODY_BYTES) {
            throw new PayloadTooLarge("The request body exceeds the " + TaskHttpHandler.DEFAULT_MAX_BODY_BYTES + "-byte limit");
        }
        byte[] bytes = request.getInputStream().readNBytes(TaskHttpHandler.DEFAULT_MAX_BODY_BYTES + 1);
        if (bytes.length > TaskHttpHandler.DEFAULT_MAX_BODY_BYTES) {
            throw new PayloadTooLarge("The request body exceeds the " + TaskHttpHandler.DEFAULT_MAX_BODY_BYTES + "-byte limit");
        }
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
        throw new BadRequest("The body is a JSON object, such as {\"ids\": \"1,2\"}");
    }

    private static boolean isJsonContentType(@Nullable String contentType) {
        if (contentType == null) {
            return false;
        }
        int semi = contentType.indexOf(';');
        String mediaType = (semi >= 0 ? contentType.substring(0, semi) : contentType).strip().toLowerCase(Locale.ROOT);
        return mediaType.equals("application/json");
    }

    private void write(HttpServletResponse response, OperatorResponse answer) throws IOException {
        response.setStatus(answer.status());
        Object body = answer.body();
        if (body != null) {
            byte[] bytes = json.writeValueAsBytes(body);
            response.setContentType("application/json");
            response.setContentLength(bytes.length);
            response.getOutputStream().write(bytes);
        }
    }

    private static final class BadRequest extends RuntimeException {
        BadRequest(String message) {
            super(message);
        }
    }

    private static final class UnsupportedMediaType extends RuntimeException {
        UnsupportedMediaType(String message) {
            super(message);
        }
    }

    private static final class PayloadTooLarge extends RuntimeException {
        PayloadTooLarge(String message) {
            super(message);
        }
    }
}
