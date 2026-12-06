package io.github.khopland.pgtasks.feed.web;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/** An HTTP server in the test's JVM serving feeds, event streams and logs that tests change as they go. */
final class TestServer implements AutoCloseable {

    private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
    private static final Pattern RANGE = Pattern.compile("bytes=(\\d+)-(\\d*)");

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final AtomicInteger names = new AtomicInteger();

    TestServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setExecutor(executor);
        server.start();
    }

    URI uri(String path) {
        return URI.create("http://localhost:" + server.getAddress().getPort() + path);
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }

    enum Format { ATOM, RSS, JSON }

    /** A feed served in pages of {@code pageSize} items, newest first, each page linking to the next older one. */
    Feed feed(Format format, int pageSize) {
        Feed feed = new Feed(format, pageSize, "/feed/" + names.incrementAndGet());
        server.createContext(feed.path, feed::handle);
        return feed;
    }

    /** An event stream that sends the events after the {@code Last-Event-ID} asked for, and those added in the next two seconds. */
    Events events() {
        Events events = new Events("/events/" + names.incrementAndGet());
        server.createContext(events.path, events::handle);
        return events;
    }

    /** Bytes served by range. */
    Bytes bytes() {
        Bytes bytes = new Bytes("/bytes/" + names.incrementAndGet());
        server.createContext(bytes.path, bytes::handle);
        return bytes;
    }

    record Item(String id, Instant time, String title, boolean undated) {
    }

    final class Feed {

        final Format format;
        final int pageSize;
        final String path;
        final List<Item> items = new CopyOnWriteArrayList<>();
        final AtomicInteger requests = new AtomicInteger();
        final AtomicInteger notModified = new AtomicInteger();
        volatile boolean paged = true;
        volatile boolean etags = true;
        private final AtomicInteger next = new AtomicInteger();

        Feed(Format format, int pageSize, String path) {
            this.format = format;
            this.pageSize = pageSize;
            this.path = path;
        }

        URI uri() {
            return TestServer.this.uri(path);
        }

        /** Adds items a second apart, after the newest, and says their ids. */
        List<String> add(int count) {
            List<String> ids = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int n = next.getAndIncrement();
                Item item = new Item("item-" + n, START.plusSeconds(n), "Item " + n, false);
                items.add(item);
                ids.add(item.id());
            }
            return ids;
        }

        void add(Item item) {
            items.add(item);
        }

        void replace(String id, Item item) {
            items.removeIf(existing -> existing.id().equals(id));
            items.add(item);
        }

        /** Keeps only the newest {@code count} items. */
        void keepNewest(int count) {
            List<Item> newest = newestFirst();
            items.retainAll(newest.subList(0, Math.min(count, newest.size())));
        }

        private List<Item> newestFirst() {
            return items.stream().sorted(Comparator.comparing(Item::time).thenComparing(Item::id).reversed()).toList();
        }

        void handle(HttpExchange exchange) throws IOException {
            requests.incrementAndGet();
            String query = exchange.getRequestURI().getQuery();
            int page = query != null && query.startsWith("page=") ? Integer.parseInt(query.substring(5)) : 1;
            List<Item> all = newestFirst();
            int from = (page - 1) * pageSize;
            List<Item> shown = paged ? all.subList(Math.min(from, all.size()), Math.min(from + pageSize, all.size()))
                : all.subList(0, Math.min(pageSize, all.size()));
            String older = paged && from + pageSize < all.size() ? path + "?page=" + (page + 1) : null;
            String body = switch (format) {
                case ATOM -> atom(shown, older);
                case RSS -> rss(shown, older);
                case JSON -> json(shown, older);
            };
            String etag = "\"" + Integer.toHexString(body.hashCode()) + "\"";
            if (etags) {
                exchange.getResponseHeaders().set("ETag", etag);
                if (etag.equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                    notModified.incrementAndGet();
                    exchange.sendResponseHeaders(304, -1);
                    exchange.close();
                    return;
                }
            }
            exchange.getResponseHeaders().set("Content-Type", switch (format) {
                case ATOM -> "application/atom+xml";
                case RSS -> "application/rss+xml";
                case JSON -> "application/feed+json";
            });
            send(exchange, 200, body.getBytes(StandardCharsets.UTF_8));
        }

        private String atom(List<Item> shown, String older) {
            StringBuilder xml = new StringBuilder("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<feed xmlns=\"http://www.w3.org/2005/Atom\" "
                + "xmlns:x=\"urn:example\"><id>urn:feed</id><title>Test</title><updated>2026-01-01T00:00:00Z</updated>");
            if (older != null) {
                xml.append("<link rel=\"next\" href=\"").append(older).append("\"/>");
            }
            for (Item item : shown) {
                xml.append("<entry><id>").append(item.id()).append("</id><title>").append(item.title()).append("</title>");
                if (!item.undated()) {
                    xml.append("<updated>").append(item.time()).append("</updated>");
                }
                xml.append("<link href=\"/items/").append(item.id()).append("\"/><summary>About ").append(item.id())
                    .append("</summary><x:extra>").append(item.id()).append("</x:extra></entry>");
            }
            return xml.append("</feed>").toString();
        }

        private String rss(List<Item> shown, String older) {
            StringBuilder xml = new StringBuilder("<?xml version=\"1.0\"?>\n<rss version=\"2.0\" xmlns:atom=\"http://www.w3.org/2005/Atom\">"
                + "<channel><title>Test</title><link>http://example.com/</link><description>Test</description>");
            if (older != null) {
                xml.append("<atom:link rel=\"next\" href=\"").append(older).append("\"/>");
            }
            for (Item item : shown) {
                xml.append("<item><guid isPermaLink=\"false\">").append(item.id()).append("</guid><title>").append(item.title())
                    .append("</title><link>/items/").append(item.id()).append("</link>");
                if (!item.undated()) {
                    xml.append("<pubDate>").append(DateTimeFormatter.RFC_1123_DATE_TIME.format(item.time().atOffset(ZoneOffset.UTC)))
                        .append("</pubDate>");
                }
                xml.append("<description>About ").append(item.id()).append("</description></item>");
            }
            return xml.append("</channel></rss>").toString();
        }

        private String json(List<Item> shown, String older) {
            StringBuilder json = new StringBuilder("{\"version\":\"https://jsonfeed.org/version/1.1\",\"title\":\"Test\"");
            if (older != null) {
                json.append(",\"next_url\":\"").append(older).append('"');
            }
            json.append(",\"items\":[");
            for (int i = 0; i < shown.size(); i++) {
                Item item = shown.get(i);
                json.append(i == 0 ? "" : ",").append("{\"id\":\"").append(item.id()).append("\",\"title\":\"").append(item.title())
                    .append("\",\"url\":\"/items/").append(item.id()).append("\",\"summary\":\"About ").append(item.id()).append('"');
                if (!item.undated()) {
                    json.append(",\"date_modified\":\"").append(item.time()).append('"');
                }
                json.append(",\"_extra\":{\"n\":1}}");
            }
            return json.append("]}").toString();
        }
    }

    final class Events {

        final String path;
        final List<String> events = new CopyOnWriteArrayList<>();
        final Map<String, String> lastEventIds = new ConcurrentHashMap<>();
        final AtomicInteger connections = new AtomicInteger();

        Events(String path) {
            this.path = path;
        }

        URI uri() {
            return TestServer.this.uri(path);
        }

        /** Adds events, numbered from 1, and says their data. */
        List<String> add(int count) {
            List<String> added = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                String data = "event-" + (events.size() + 1);
                events.add(data);
                added.add(data);
            }
            return added;
        }

        void handle(HttpExchange exchange) throws IOException {
            connections.incrementAndGet();
            String last = exchange.getRequestHeaders().getFirst("Last-Event-ID");
            lastEventIds.put("last", last == null ? "" : last);
            int sent = last == null ? 0 : Integer.parseInt(last);
            exchange.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
            exchange.sendResponseHeaders(200, 0);
            long until = System.nanoTime() + 2_000_000_000L;
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(": hello\n\n".getBytes(StandardCharsets.UTF_8));
                out.flush();
                while (System.nanoTime() < until) {
                    while (sent < events.size()) {
                        String data = events.get(sent);
                        sent++;
                        out.write(("id: " + sent + "\nevent: tick\ndata: " + data + "\n\n").getBytes(StandardCharsets.UTF_8));
                    }
                    out.flush();
                    Thread.sleep(10);
                }
            } catch (IOException | InterruptedException e) {
                // The client went away.
            }
        }
    }

    final class Bytes {

        final String path;
        volatile byte[] content = new byte[0];
        volatile boolean ranges = true;

        Bytes(String path) {
            this.path = path;
        }

        URI uri() {
            return TestServer.this.uri(path);
        }

        synchronized void append(byte[] more) {
            byte[] joined = new byte[content.length + more.length];
            System.arraycopy(content, 0, joined, 0, content.length);
            System.arraycopy(more, 0, joined, content.length, more.length);
            content = joined;
        }

        void handle(HttpExchange exchange) throws IOException {
            byte[] bytes = content;
            String range = exchange.getRequestHeaders().getFirst("Range");
            Matcher matcher = range == null ? null : RANGE.matcher(range);
            if (!ranges || matcher == null || !matcher.matches()) {
                send(exchange, 200, bytes);
                return;
            }
            long start = Long.parseLong(matcher.group(1));
            if (start >= bytes.length) {
                exchange.getResponseHeaders().set("Content-Range", "bytes */" + bytes.length);
                exchange.sendResponseHeaders(416, -1);
                exchange.close();
                return;
            }
            long end = matcher.group(2).isEmpty() ? bytes.length - 1 : Math.min(Long.parseLong(matcher.group(2)), bytes.length - 1);
            exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + bytes.length);
            byte[] part = new byte[(int) (end - start + 1)];
            System.arraycopy(bytes, (int) start, part, 0, part.length);
            send(exchange, 206, part);
        }
    }

    private static void send(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }
}
