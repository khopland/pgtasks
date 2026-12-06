package com.example.feed;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;

/**
 * Writes a {@link JsonSeqLog} as a producer would: each record to the newest segment of its
 * partition, starting the next segment every few records.
 */
final class LogWriter {

    private final Path root;
    private final int perSegment;
    private final Map<String, Integer> written = new HashMap<>();

    LogWriter(Path root, int perSegment) {
        this.root = root;
        this.perSegment = perSegment;
    }

    /** Appends a record: a record separator, the JSON text, and a line feed. */
    void append(String partition, String json) throws IOException {
        int index = written.merge(partition, 1, Integer::sum) - 1;
        write(partition, index / perSegment, "\u001e" + json + "\n");
    }

    /** Writes bytes as they are to the newest segment of a partition, as a writer cut off midway does. */
    void write(String partition, String raw) throws IOException {
        write(partition, Math.max(0, written.getOrDefault(partition, 0) - 1) / perSegment, raw);
    }

    private void write(String partition, long segment, String raw) throws IOException {
        Path directory = Files.createDirectories(root.resolve(partition));
        Files.writeString(directory.resolve(JsonSeqLog.segmentName(segment)), raw, StandardCharsets.UTF_8,
            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
}
