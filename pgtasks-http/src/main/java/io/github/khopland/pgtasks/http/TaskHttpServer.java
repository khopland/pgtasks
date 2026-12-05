package io.github.khopland.pgtasks.http;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.khopland.pgtasks.engine.TaskEngine;

import org.jspecify.annotations.Nullable;
import tools.jackson.databind.json.JsonMapper;

/**
 * Standalone embedded HTTP server serving the pgtasks dashboard and operator REST API over JDK
 * {@link HttpServer} with virtual threads, for applications running {@code pgtasks-engine} without
 * Spring Boot.
 *
 * <pre>{@code
 * try (TaskHttpServer ops = TaskHttpServer.builder(engine)
 *         .bind("127.0.0.1", 8085)
 *         .build()
 *         .start()) {
 *     // Dashboard at http://127.0.0.1:8085/pgtasks/
 * }
 * }</pre>
 */
public final class TaskHttpServer implements AutoCloseable {

    private final InetSocketAddress bindAddress;
    private final TaskHttpHandler handler;
    private volatile @Nullable HttpServer server;
    private volatile @Nullable ExecutorService executor;

    private TaskHttpServer(Builder builder) {
        this.bindAddress = builder.bindAddress;
        this.handler = builder.handlerBuilder.build();
    }

    /** Starts building a {@link TaskHttpServer} for the given engine. */
    public static Builder builder(TaskEngine engine) {
        return new Builder(engine);
    }

    /** Starts listening on the configured address and returns this server. */
    public synchronized TaskHttpServer start() {
        if (server != null) {
            return this;
        }
        try {
            HttpServer http = HttpServer.create(bindAddress, 0);
            ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
            http.setExecutor(pool);
            http.createContext(handler.basePath().isEmpty() ? "/" : handler.basePath(), handler);
            http.start();
            this.server = http;
            this.executor = pool;
            return this;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to start TaskHttpServer on " + bindAddress, e);
        }
    }

    /** The actual bound port (useful when binding to port {@code 0} in tests). */
    public int port() {
        HttpServer current = server;
        if (current == null) {
            throw new IllegalStateException("TaskHttpServer is not started");
        }
        return current.getAddress().getPort();
    }

    /** The underlying {@link TaskHttpHandler}, which can also be mounted into an existing {@link HttpServer}. */
    public TaskHttpHandler handler() {
        return handler;
    }

    @Override
    public synchronized void close() {
        HttpServer current = server;
        ExecutorService pool = executor;
        server = null;
        executor = null;
        if (current != null) {
            current.stop(1);
        }
        if (pool != null) {
            pool.close();
        }
    }

    /** Builds a {@link TaskHttpServer}. */
    public static final class Builder {

        private final TaskHttpHandler.Builder handlerBuilder;
        private InetSocketAddress bindAddress = new InetSocketAddress(InetAddress.getLoopbackAddress(), 0);

        private Builder(TaskEngine engine) {
            this.handlerBuilder = TaskHttpHandler.builder(engine);
        }

        /** Host and port to bind to; defaults to loopback on an ephemeral port. */
        @SuppressWarnings("AddressSelection")
        public Builder bind(String host, int port) {
            this.bindAddress = new InetSocketAddress(Objects.requireNonNull(host, "host"), port);
            return this;
        }

        /** Bind address; defaults to {@code 127.0.0.1:0}. */
        public Builder bind(InetSocketAddress address) {
            this.bindAddress = Objects.requireNonNull(address, "address");
            return this;
        }

        /** Base path for the dashboard ({@code /pgtasks} by default); API is served at {@code <basePath>/api}. */
        public Builder basePath(String basePath) {
            handlerBuilder.basePath(basePath);
            return this;
        }

        /** Whether payloads, outputs, headers, and error messages are shown; {@code false} by default. */
        public Builder showValues(boolean showValues) {
            handlerBuilder.showValues(showValues);
            return this;
        }

        /** When {@code true}, write actions return 403 and the dashboard hides write buttons; {@code false} by default. */
        public Builder readOnly(boolean readOnly) {
            handlerBuilder.readOnly(readOnly);
            return this;
        }

        /** Custom authorization policy; replaces the default {@code showValues}/{@code readOnly} policy when set. */
        public Builder authorizer(OperatorAuthorizer authorizer) {
            handlerBuilder.authorizer(authorizer);
            return this;
        }

        /** Resolves the {@link OperatorCaller} from each incoming HTTP exchange; defaults to {@link OperatorCaller#ANONYMOUS}. */
        public Builder callerResolver(Function<HttpExchange, OperatorCaller> callerResolver) {
            handlerBuilder.callerResolver(callerResolver);
            return this;
        }

        /** Registers an audit listener notified of every mutating action and every denied request. */
        public Builder auditListener(TaskAuditListener listener) {
            handlerBuilder.auditListener(listener);
            return this;
        }

        /** Registers multiple audit listeners in order. */
        public Builder auditListeners(List<TaskAuditListener> listeners) {
            handlerBuilder.auditListeners(listeners);
            return this;
        }

        /** Custom Jackson 3 {@link JsonMapper}. */
        public Builder jsonMapper(JsonMapper json) {
            handlerBuilder.jsonMapper(json);
            return this;
        }

        /** Maximum allowed request body size in bytes for API {@code POST} requests; defaults to 1 MiB. */
        public Builder maxBodyBytes(int maxBodyBytes) {
            handlerBuilder.maxBodyBytes(maxBodyBytes);
            return this;
        }

        /** Builds the server (call {@link TaskHttpServer#start()} to begin listening). */
        public TaskHttpServer build() {
            return new TaskHttpServer(this);
        }
    }
}
