package com.example.feed;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import io.github.khopland.pgtasks.feed.source.Bounded;
import io.github.khopland.pgtasks.feed.source.CursorCodec;
import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.source.SeeksToLatest;

/**
 * A log of JSON text sequences (RFC 7464) split into segments, read as a feed: one directory per
 * partition, each holding numbered segments that a writer appends to and rotates.
 *
 * <pre>
 * orders/
 *   eu/00000000000000000000.json-seq    written in full, never again
 *   eu/00000000000000000001.json-seq    the newest: appended to
 *   us/00000000000000000000.json-seq
 * </pre>
 *
 * <p>Each record is a record separator (0x1E), a JSON text on one line, and a line feed, as a
 * writer of compact JSON makes them. A writer appends to the newest segment of a partition, and
 * rotates by creating the next; it never writes to a segment once the next one exists. A segment
 * can be deleted once every feed has read past it.
 *
 * <p>The cursor is a {@link Position}: the segment of the last record read and the byte offset
 * just after it, stored as {@code segment:offset}. It is {@link Bounded}, since each record says
 * where it ends and positions order by segment and then offset, so parts of the log can be read
 * again; and {@link SeeksToLatest}, so an operator can skip what is there.
 */
public final class JsonSeqLog implements CursorSource<LogRecord, Position>, Bounded<LogRecord, Position>, SeeksToLatest<Position> {

    private static final System.Logger LOGGER = System.getLogger(JsonSeqLog.class.getName());
    private static final Pattern SEGMENT = Pattern.compile("(\\d{1,18})\\.json-seq");
    private static final int RS = 0x1E;
    private static final int LF = '\n';

    private final Path root;

    /** The log under this directory, whose directories are its partitions. */
    public JsonSeqLog(Path root) {
        if (!Files.isDirectory(root)) {
            throw new IllegalArgumentException("A log is a directory of partitions, and " + root + " isn't a directory");
        }
        this.root = root;
    }

    /** The name of a segment's file: its number, padded so that names sort as numbers do. */
    public static String segmentName(long segment) {
        return "%018d.json-seq".formatted(segment);
    }

    /** One per directory under the root, by name; a directory made later is read from the feed's next keeper run on. */
    @Override
    public List<String> partitions() throws IOException {
        try (Stream<Path> children = Files.list(root)) {
            return children.filter(Files::isDirectory)
                .map(child -> child.getFileName().toString())
                .filter(name -> !name.startsWith("."))
                .sorted()
                .toList();
        }
    }

    @Override
    public CursorCodec<Position> cursors() {
        return Position.CODEC;
    }

    @Override
    public Position beginning(String partition) {
        return Position.BEGINNING;
    }

    /**
     * The records after the cursor, on from its segment to the newest. A record still being
     * written at the end of the newest segment is left for a later read.
     */
    @Override
    public Page<LogRecord, Position> read(String partition, Position cursor, int max) throws IOException {
        List<LogRecord> records = new ArrayList<>();
        List<Long> segments = segments(partition);
        for (int i = 0; i < segments.size() && records.size() < max; i++) {
            long segment = segments.get(i);
            if (segment < cursor.segment()) {
                continue;
            }
            long from = segment == cursor.segment() ? cursor.offset() : 0;
            try (Segment reader = new Segment(partition, segment, from, i == segments.size() - 1)) {
                while (records.size() < max) {
                    LogRecord record = reader.next();
                    if (record == null) {
                        break;
                    }
                    records.add(record);
                }
            } catch (NoSuchFileException e) {
                // Deleted since it was listed: what it had was read, or is gone.
            }
        }
        if (records.isEmpty()) {
            return Page.empty(cursor);
        }
        Position next = records.getLast().after();
        return records.size() == max ? Page.more(records, next) : Page.last(records, next);
    }

    @Override
    public Position after(String partition, LogRecord record) {
        return record.after();
    }

    @Override
    public int compare(String partition, Position left, Position right) {
        return left.compareTo(right);
    }

    /** Just after the last whole record of the newest segment. */
    @Override
    public Position latest(String partition) throws IOException {
        List<Long> segments = segments(partition);
        if (segments.isEmpty()) {
            return Position.BEGINNING;
        }
        long newest = segments.getLast();
        Position end = new Position(newest, 0);
        try (Segment reader = new Segment(partition, newest, 0, true)) {
            for (LogRecord record = reader.next(); record != null; record = reader.next()) {
                end = record.after();
            }
        }
        return end;
    }

    @Override
    public String toString() {
        return "JsonSeqLog[" + root + "]";
    }

    private List<Long> segments(String partition) throws IOException {
        try (Stream<Path> files = Files.list(root.resolve(partition))) {
            return files.map(file -> SEGMENT.matcher(file.getFileName().toString()))
                .filter(Matcher::matches)
                .map(match -> Long.parseLong(match.group(1)))
                .sorted()
                .toList();
        }
    }

    /** One segment, read record by record from an offset. */
    private final class Segment implements AutoCloseable {

        private final String partition;
        private final long segment;
        private final boolean newest;
        private final FileChannel channel;
        private final InputStream in;
        private long position;
        private boolean warned;

        Segment(String partition, long segment, long from, boolean newest) throws IOException {
            this.partition = partition;
            this.segment = segment;
            this.newest = newest;
            this.channel = FileChannel.open(root.resolve(partition).resolve(segmentName(segment)), StandardOpenOption.READ);
            long size = channel.size();
            if (from > size) {
                channel.close();
                throw new IllegalStateException("Segment " + segment + " of partition " + partition + " ends at " + size
                    + ", before the cursor at " + from + ": segments are only appended to");
            }
            channel.position(from);
            this.in = new BufferedInputStream(Channels.newInputStream(channel), 64 * 1024);
            this.position = from;
        }

        /** The next record, or null at the end of the segment or of what was written of it. */
        LogRecord next() throws IOException {
            ByteArrayOutputStream text = new ByteArrayOutputStream();
            long start = -1;
            for (int b = in.read(); b >= 0; b = in.read()) {
                long at = position++;
                if (b == RS) {
                    if (start >= 0) {
                        warn("the record at " + start + " has no line feed before the next one, and is skipped");
                    }
                    start = at;
                    text.reset();
                } else if (start < 0) {
                    if (!Character.isWhitespace(b)) {
                        warn("bytes at " + at + " are outside any record, and skipped");
                    }
                } else if (b == LF) {
                    String json = text.toString(StandardCharsets.UTF_8).strip();
                    if (!json.isEmpty()) {
                        return new LogRecord(partition, new Position(segment, start), new Position(segment, position), json);
                    }
                    start = -1;
                } else {
                    text.write(b);
                }
            }
            if (start >= 0 && !newest) {
                warn("the record at " + start + " was cut short when the segment was rotated, and is skipped");
            }
            return null;
        }

        private void warn(String what) {
            if (!warned) {
                warned = true;
                LOGGER.log(System.Logger.Level.WARNING, "In segment {0} of partition {1} of {2}, {3}", segment, partition, root, what);
            }
        }

        @Override
        public void close() throws IOException {
            channel.close();
        }
    }
}
