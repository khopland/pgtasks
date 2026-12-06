package io.github.khopland.pgtasks.feed.web;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import io.github.khopland.pgtasks.feed.source.FeedSource;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What an {@link HttpByteLog} does with answers it can't use. */
class HttpByteLogTest {

    /** More than the sockets between the server and the client buffer, so the server waits until the body is read or closed. */
    private static final int BODY = 64 * 1024 * 1024;

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private HttpServer server;

    @AfterEach
    void stop() {
        if (server != null) {
            server.stop(0);
        }
        executor.shutdownNow();
    }

    /** A body the read doesn't use is closed, so its connection is let go rather than held until the source closes. */
    @Test
    void a_range_it_can_not_read_closes_the_body() throws Exception {
        CountDownLatch sent = new CountDownLatch(1);
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setExecutor(executor);
        server.createContext("/log", exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().set("Content-Range", "not a range");
                exchange.sendResponseHeaders(206, BODY);
                OutputStream out = exchange.getResponseBody();
                byte[] chunk = new byte[64 * 1024];
                for (int written = 0; written < BODY; written += chunk.length) {
                    out.write(chunk);
                }
            } catch (IOException closedByTheClient) {
                // What the test waits for.
            } finally {
                sent.countDown();
            }
        });
        server.start();
        HttpByteLog log = HttpByteLog.builder(URI.create("http://localhost:" + server.getAddress().getPort() + "/log")).build();
        try {
            assertThatThrownBy(() -> log.read(FeedSource.SINGLE, 0, 100)).isInstanceOf(IOException.class).hasMessageContaining("Content-Range");

            assertThat(sent.await(10, TimeUnit.SECONDS)).as("the server stopped sending once the body was closed").isTrue();
        } finally {
            log.close();
        }
    }
}
