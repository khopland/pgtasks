package io.github.khopland.pgtasks.http;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.github.khopland.pgtasks.engine.TaskEngine;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * {@link HttpHandler} serving the pgtasks web dashboard and JSON operator API over JDK
 * {@code HttpServer}, with no Spring dependency.
 *
 * <p>Mounted at a base path such as {@code /pgtasks}, it serves:
 * <ul>
 *   <li>{@code GET <basePath>/} and static assets ({@code app.js}, {@code app.css},
 *       {@code favicon.svg}, {@code config.json}) with strict CSP and frame headers;</li>
 *   <li>{@code <basePath>/api/...}: the full operator REST API powered by {@link OperatorApi}.</li>
 * </ul>
 */
public final class TaskHttpHandler implements HttpHandler {

    /** Default maximum request body size for API {@code POST} requests: 1 MiB. */
    public static final int DEFAULT_MAX_BODY_BYTES = 1_048_576;

    static final String DASHBOARD_LOCATION = "META-INF/pgtasks/dashboard/";
    static final String HIDDEN = OperatorApi.HIDDEN;
    private static final String CSP = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; "
        + "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";
    private static final Map<String, String> STATIC_FILES = Map.of(
        "index.html", "text/html;charset=UTF-8",
        "app.js", "text/javascript;charset=UTF-8",
        "app.css", "text/css;charset=UTF-8",
        "favicon.svg", "image/svg+xml");
    private static final Logger LOGGER = LoggerFactory.getLogger(TaskHttpHandler.class);

    private final OperatorApi api;
    private final String basePath;
    private final Function<HttpExchange, OperatorCaller> callerResolver;
    private final JsonMapper json;
    private final int maxBodyBytes;
    private final Map<String, byte[]> assets = new LinkedHashMap<>();

    private TaskHttpHandler(Builder builder) {
        OperatorAuthorizer effectiveAuthorizer = builder.authorizer != null
            ? builder.authorizer
            : OperatorAuthorizer.defaults(builder.showValues, builder.readOnly);
        this.api = OperatorApi.builder(builder.engine)
            .authorizer(effectiveAuthorizer)
            .auditListeners(builder.auditListeners)
            .build();
        this.basePath = normalizeBasePath(builder.basePath);
        this.callerResolver = builder.callerResolver;
        this.json = builder.json;
        this.maxBodyBytes = builder.maxBodyBytes;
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

    /** The underlying transport-agnostic {@link OperatorApi}. */
    public OperatorApi api() {
        return api;
    }

    /** Builds a {@link TaskHttpHandler}. */
    public static final class Builder {

        private final TaskEngine engine;
        private String basePath = "/pgtasks";
        private boolean showValues;
        private boolean readOnly;
        private @Nullable OperatorAuthorizer authorizer;
        private Function<HttpExchange, OperatorCaller> callerResolver = exchange -> OperatorCaller.ANONYMOUS;
        private final List<TaskAuditListener> auditListeners = new ArrayList<>();
        private JsonMapper json = JsonMapper.builder().build();
        private int maxBodyBytes = DEFAULT_MAX_BODY_BYTES;

        private Builder(TaskEngine engine) {
            this.engine = Objects.requireNonNull(engine, "engine");
        }

        /** Base path where the dashboard is served (API lives at {@code <basePath>/api}); {@code /pgtasks} by default. */
        public Builder basePath(String basePath) {
            this.basePath = Objects.requireNonNull(basePath, "basePath");
            return this;
        }

        /** Whether payloads, outputs, headers, and error messages are visible when no custom {@link #authorizer} is set; {@code false} by default. */
        public Builder showValues(boolean showValues) {
            this.showValues = showValues;
            return this;
        }

        /** When {@code true} and no custom {@link #authorizer} is set, mutating actions return 403 and the dashboard hides write buttons; {@code false} by default. */
        public Builder readOnly(boolean readOnly) {
            this.readOnly = readOnly;
            return this;
        }

        /** Custom authorization policy; replaces the default {@code showValues}/{@code readOnly} policy when set. */
        public Builder authorizer(OperatorAuthorizer authorizer) {
            this.authorizer = Objects.requireNonNull(authorizer, "authorizer");
            return this;
        }

        /** Resolves the {@link OperatorCaller} from each incoming HTTP exchange; defaults to {@link OperatorCaller#ANONYMOUS}. */
        public Builder callerResolver(Function<HttpExchange, OperatorCaller> callerResolver) {
            this.callerResolver = Objects.requireNonNull(callerResolver, "callerResolver");
            return this;
        }

        /** Registers an audit listener notified of every mutating action and every denied request. */
        public Builder auditListener(TaskAuditListener listener) {
            this.auditListeners.add(Objects.requireNonNull(listener, "listener"));
            return this;
        }

        /** Registers multiple audit listeners in order. */
        public Builder auditListeners(List<TaskAuditListener> listeners) {
            Objects.requireNonNull(listeners, "listeners").forEach(this::auditListener);
            return this;
        }

        /** Custom Jackson 3 {@link JsonMapper} for API responses. */
        public Builder jsonMapper(JsonMapper json) {
            this.json = Objects.requireNonNull(json, "json");
            return this;
        }

        /** Maximum allowed request body size in bytes for API {@code POST} requests; defaults to 1 MiB. */
        public Builder maxBodyBytes(int maxBodyBytes) {
            if (maxBodyBytes < 1) {
                throw new IllegalArgumentException("maxBodyBytes must be at least 1, not " + maxBodyBytes);
            }
            this.maxBodyBytes = maxBodyBytes;
            return this;
        }

        /** Builds the {@link TaskHttpHandler}. */
        public TaskHttpHandler build() {
            return new TaskHttpHandler(this);
        }
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        // The error is answered inside the try: once the exchange is closed, the client only sees the connection drop.
        try (exchange) {
            try {
                route(exchange);
            } catch (Exception e) {
                LOGGER.warn("Unhandled error serving {}: {}", exchange.getRequestURI(), e.getMessage(), e);
                if (exchange.getResponseCode() == -1) {
                    sendJson(exchange, 500, Map.of("error", Objects.requireNonNullElse(e.getMessage(), e.getClass().getSimpleName())));
                }
            }
        }
    }

    private void route(HttpExchange exchange) throws IOException {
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
        exchange.getResponseHeaders().set("X-Frame-Options", "DENY");
        exchange.getResponseHeaders().set("Referrer-Policy", "no-referrer");
        List<String> parts = splitSegments(rest);
        String method = exchange.getRequestMethod();
        Map<String, String> query = parseQuery(exchange.getRequestURI().getRawQuery());
        Map<String, Object> body;
        try {
            body = method.equals("POST") ? readBody(exchange) : Map.of();
        } catch (UnsupportedMediaType e) {
            sendJson(exchange, 415, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "Content-Type must be application/json")));
            return;
        } catch (PayloadTooLarge e) {
            sendJson(exchange, 413, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "request body too large")));
            return;
        } catch (BadRequest e) {
            sendJson(exchange, 400, Map.of("error", Objects.requireNonNullElse(e.getMessage(), "invalid request")));
            return;
        }
        OperatorCaller caller = callerResolver.apply(exchange);
        OperatorResponse response = api.dispatch(method, parts, query, body, caller);
        if (response.body() == null) {
            exchange.sendResponseHeaders(response.status(), -1);
        } else {
            sendJson(exchange, response.status(), response.body());
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> readBody(HttpExchange exchange) throws IOException {
        if (!isJsonContentType(exchange.getRequestHeaders().getFirst("Content-Type"))) {
            throw new UnsupportedMediaType("Content-Type must be application/json");
        }
        String contentLength = exchange.getRequestHeaders().getFirst("Content-Length");
        if (contentLength != null) {
            try {
                if (Long.parseLong(contentLength.strip()) > maxBodyBytes) {
                    throw new PayloadTooLarge("The request body exceeds the " + maxBodyBytes + "-byte limit");
                }
            } catch (NumberFormatException ignored) {
                // Fall through to bounded stream read.
            }
        }
        byte[] bytes = exchange.getRequestBody().readNBytes(maxBodyBytes + 1);
        if (bytes.length > maxBodyBytes) {
            throw new PayloadTooLarge("The request body exceeds the " + maxBodyBytes + "-byte limit");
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
        throw new BadRequest("The body must be a JSON object");
    }

    private static boolean isJsonContentType(@Nullable String contentType) {
        if (contentType == null) {
            return false;
        }
        int semi = contentType.indexOf(';');
        String mediaType = (semi >= 0 ? contentType.substring(0, semi) : contentType).strip().toLowerCase(Locale.ROOT);
        return mediaType.equals("application/json");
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

    private static final class BadRequest extends RuntimeException {
        BadRequest(@Nullable String message) {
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
