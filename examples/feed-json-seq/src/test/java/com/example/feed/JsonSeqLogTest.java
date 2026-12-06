package com.example.feed;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.test.CursorSourceTck;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The log passes the TCK every cursor source must pass, with segments rotated every four records
 * so that reads cross from one to the next; and the tests after the TCK's are of what is its own.
 */
class JsonSeqLogTest extends CursorSourceTck<LogRecord, Position> {

    private static final Pattern ID = Pattern.compile("\"id\":\"([^\"]*)\"");

    @TempDir
    Path root;

    private LogWriter writer;
    private int appended;

    @Override
    protected CursorSource<LogRecord, Position> newSource() throws IOException {
        Files.createDirectories(root.resolve("eu"));
        Files.createDirectories(root.resolve("us"));
        writer = new LogWriter(root, 4);
        return new JsonSeqLog(root);
    }

    @Override
    protected List<String> append(CursorSource<LogRecord, Position> source, String partition, int count) throws IOException {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = partition + "-" + appended++;
            writer.append(partition, "{\"id\":\"" + id + "\",\"total\":" + i + "}");
            ids.add(id);
        }
        return ids;
    }

    @Override
    protected String id(LogRecord record) {
        Matcher id = ID.matcher(record.json());
        assertThat(id.find()).as("an id in %s", record.json()).isTrue();
        return id.group(1);
    }

    private List<String> ids(Page<LogRecord, Position> page) {
        return page.entries().stream().map(this::id).toList();
    }

    @Test
    void its_partitions_are_its_directories() throws Exception {
        Files.createDirectories(root.resolve("asia"));
        Files.createDirectories(root.resolve(".staging"));
        Files.writeString(root.resolve("README"), "not a partition");
        assertThat(source().partitions()).containsExactly("asia", "eu", "us");
    }

    @Test
    void a_record_being_written_is_read_once_it_is_whole() throws Exception {
        writer.append("eu", "{\"id\":\"a\"}");
        writer.write("eu", "\u001e{\"id\":\"b\"");
        Page<LogRecord, Position> first = source().read("eu", Position.BEGINNING, 10);
        assertThat(ids(first)).containsExactly("a");
        assertThat(source().read("eu", first.next(), 10).entries()).isEmpty();
        writer.write("eu", "}\n");
        assertThat(ids(source().read("eu", first.next(), 10))).containsExactly("b");
    }

    @Test
    void a_record_cut_short_is_skipped() throws Exception {
        writer.append("eu", "{\"id\":\"a\"}");
        writer.write("eu", "\u001e{\"id\":");
        writer.append("eu", "{\"id\":\"b\"}");
        writer.append("eu", "{\"id\":\"c\"}");
        writer.append("eu", "{\"id\":\"d\"}");
        writer.write("eu", "\u001e{\"id\":\"cut off by the rotation");
        writer.append("eu", "{\"id\":\"e\"}");
        assertThat(ids(source().read("eu", Position.BEGINNING, 10))).containsExactly("a", "b", "c", "d", "e");
    }

    @Test
    void a_cursor_past_the_end_of_its_segment_is_refused() throws Exception {
        writer.append("eu", "{\"id\":\"a\"}");
        assertThatThrownBy(() -> source().read("eu", new Position(0, 1_000), 10))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("before the cursor");
    }

    @Test
    void positions_are_stored_as_segment_and_offset() {
        assertThat(Position.CODEC.encode(new Position(3, 120))).isEqualTo("3:120");
        assertThat(Position.CODEC.decode("3:120")).isEqualTo(new Position(3, 120));
        assertThat(new Position(2, 900)).isLessThan(new Position(3, 0));
        assertThatThrownBy(() -> Position.CODEC.decode("120")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> Position.CODEC.decode("a:b")).isInstanceOf(IllegalArgumentException.class);
    }
}
