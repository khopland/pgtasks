package io.github.khopland.pgtasks.feed.web;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.test.CursorSourceTck;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;

/** A log of JSON-ish records in each framing, from a file or by HTTP range, passes the TCK. */
abstract class LogSourceTck extends CursorSourceTck<Framed<String>, Long> {

    private static TestServer server;
    private final AtomicInteger next = new AtomicInteger();

    @TempDir
    Path dir;

    @BeforeAll
    static void startServer() throws Exception {
        server = new TestServer();
    }

    @AfterAll
    static void stopServer() {
        server.close();
    }

    /** How a record is written in the log. */
    abstract byte[] frame(String record);

    abstract Framing framing();

    /** Appends bytes to the log the source reads. */
    abstract void write(byte[] bytes) throws Exception;

    abstract ByteLog newLog() throws Exception;

    @Override
    protected CursorSource<Framed<String>, Long> newSource() throws Exception {
        return LogSource.builder(newLog(), framing(), EntryDecoder.text()).chunkSize(64).build();
    }

    @Override
    protected List<String> append(CursorSource<Framed<String>, Long> source, String partition, int count) throws Exception {
        List<String> ids = new ArrayList<>();
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (int i = 0; i < count; i++) {
            String id = "record-" + next.getAndIncrement();
            // Every fifth record is longer than a chunk, so reads must ask for more.
            String padding = ids.size() % 5 == 4 ? ",\"pad\":\"" + "x".repeat(100) + "\"" : "";
            out.writeBytes(frame("{\"id\":\"" + id + "\"" + padding + "}"));
            ids.add(id);
        }
        write(out.toByteArray());
        return ids;
    }

    @Override
    protected String id(Framed<String> entry) {
        String value = entry.value();
        int start = value.indexOf("\"id\":\"") + 6;
        return value.substring(start, value.indexOf('"', start));
    }

    /** A file. */
    abstract static class InFile extends LogSourceTck {

        private Path file;

        @Override
        ByteLog newLog() {
            file = dir.resolve("log");
            return ByteLog.file(file);
        }

        @Override
        void write(byte[] bytes) throws Exception {
            Files.write(file, bytes, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }

    /** Bytes served by HTTP range. */
    abstract static class OverHttp extends LogSourceTck {

        private TestServer.Bytes bytes;

        @Override
        ByteLog newLog() {
            bytes = server.bytes();
            return HttpByteLog.builder(bytes.uri()).build();
        }

        @Override
        void write(byte[] more) {
            bytes.append(more);
        }
    }

    static byte[] jsonSeq(String record) {
        return ("\u001E" + record + "\n").getBytes(StandardCharsets.UTF_8);
    }

    static byte[] line(String record) {
        return (record + "\r\n").getBytes(StandardCharsets.UTF_8);
    }

    static byte[] lengthPrefixed(String record) {
        byte[] bytes = record.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(4 + bytes.length).putInt(bytes.length).put(bytes).array();
    }
}
