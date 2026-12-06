package io.github.khopland.pgtasks.feed.web;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import io.github.khopland.pgtasks.feed.source.Page;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a log does beyond the TCK: records being written, cut short or too large, and logs cut or served whole. */
class LogSourceTest {

    private static TestServer server;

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

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static List<String> values(Page<Framed<String>, Long> page) {
        return page.entries().stream().map(Framed::value).toList();
    }

    @Test
    void a_record_being_written_is_read_once_it_is_whole() throws Exception {
        Path file = dir.resolve("log.json-seq");
        LogSource<String> source = LogSource.builder(ByteLog.file(file), Framing.jsonSeq(), EntryDecoder.text()).build();
        assertThat(source.read("0", 0L, 10).entries()).as("no file yet").isEmpty();
        Files.write(file, bytes("\u001E{\"a\":1}\n\u001E{\"b\":"), StandardOpenOption.CREATE);
        Page<Framed<String>, Long> first = source.read("0", 0L, 10);
        assertThat(values(first)).containsExactly("{\"a\":1}");
        assertThat(first.next()).isEqualTo(9L);
        assertThat(source.latest("0")).isEqualTo(9L);
        Files.write(file, bytes("2}\n"), StandardOpenOption.APPEND);
        Page<Framed<String>, Long> second = source.read("0", first.next(), 10);
        assertThat(values(second)).containsExactly("{\"b\":2}");
        assertThat(second.entries().getFirst().offset()).isEqualTo(9L);
        assertThat(second.next()).isEqualTo(Files.size(file));
        assertThat(source.latest("0")).isEqualTo(Files.size(file));
    }

    @Test
    void json_seq_skips_what_isnt_a_whole_record() throws Exception {
        Path file = dir.resolve("broken.json-seq");
        Files.write(file, bytes("garbage\u001E{\"cut\":\u001E\u001E\n  \u001E {\"kept\":true} \n\u001E\"last\"\n"));
        LogSource<String> source = LogSource.builder(ByteLog.file(file), Framing.jsonSeq(), EntryDecoder.text()).build();
        Page<Framed<String>, Long> page = source.read("0", 0L, 10);
        assertThat(values(page)).containsExactly("{\"kept\":true}", "\"last\"");
        assertThat(page.next()).isEqualTo(Files.size(file));
    }

    @Test
    void lines_skip_blank_ones_and_wait_for_the_last_line_feed() throws Exception {
        Path file = dir.resolve("log.ndjson");
        Files.write(file, bytes("one\r\n\n  \ntwo\nthree"));
        LogSource<String> source = LogSource.builder(ByteLog.file(file), Framing.lines(), EntryDecoder.text()).build();
        Page<Framed<String>, Long> page = source.read("0", 0L, 10);
        assertThat(values(page)).containsExactly("one", "two");
        assertThat(source.latest("0")).isEqualTo(page.next());
        assertThat(source.read("0", 0L, 1).hasMore()).isTrue();
    }

    @Test
    void a_record_larger_than_allowed_stops_the_partition() throws Exception {
        Path file = dir.resolve("big.ndjson");
        Files.write(file, bytes("x".repeat(300) + "\n"));
        LogSource<String> source = LogSource.builder(ByteLog.file(file), Framing.lines(), EntryDecoder.text()).chunkSize(16).maxRecordSize(100).build();
        assertThatThrownBy(() -> source.read("0", 0L, 10)).hasMessageContaining("larger than the most it may be");
        LogSource<String> roomy = LogSource.builder(ByteLog.file(file), Framing.lines(), EntryDecoder.text()).chunkSize(16).build();
        assertThat(values(roomy.read("0", 0L, 10))).containsExactly("x".repeat(300));
    }

    @Test
    void a_cut_log_fails_the_read_until_an_operator_seeks() throws Exception {
        Path file = dir.resolve("cut.ndjson");
        Files.write(file, bytes("one\ntwo\n"));
        LogSource<String> source = LogSource.builder(ByteLog.file(file), Framing.lines(), EntryDecoder.text()).build();
        long end = source.read("0", 0L, 10).next();
        Files.write(file, bytes("new\n"));
        assertThatThrownBy(() -> source.read("0", end, 10)).hasMessageContaining("past the end");
        TestServer.Bytes served = server.bytes();
        served.append(bytes("a\n"));
        LogSource<String> overHttp = LogSource.builder(HttpByteLog.builder(served.uri()).build(), Framing.lines(), EntryDecoder.text()).build();
        assertThat(overHttp.read("0", 2L, 10).entries()).isEmpty();
        assertThatThrownBy(() -> overHttp.read("0", 9L, 10)).hasMessageContaining("past the end");
        overHttp.close();
    }

    @Test
    void a_server_that_ignores_ranges_is_read_whole() throws Exception {
        TestServer.Bytes served = server.bytes();
        served.ranges = false;
        served.append(bytes("{\"n\":1}\n{\"n\":2}\n"));
        HttpByteLog log = HttpByteLog.builder(served.uri()).build();
        LogSource<String> source = LogSource.builder(log, Framing.lines(), EntryDecoder.text()).build();
        Page<Framed<String>, Long> first = source.read("0", 0L, 1);
        assertThat(values(first)).containsExactly("{\"n\":1}");
        assertThat(values(source.read("0", first.next(), 10))).containsExactly("{\"n\":2}");
        assertThat(log.length("0")).isEqualTo(16L);
        assertThat(source.latest("0")).isEqualTo(16L);
        log.close();
    }

    @Test
    void a_decoder_that_fails_fails_the_read() throws Exception {
        Path file = dir.resolve("numbers.ndjson");
        Files.write(file, bytes("1\nnot a number\n3\n"));
        LogSource<Integer> source = LogSource.builder(ByteLog.file(file), Framing.lines(), record -> Integer.valueOf(new String(record, StandardCharsets.UTF_8)))
            .build();
        assertThat(source.read("0", 0L, 1).entries()).extracting(Framed::value).containsExactly(1);
        assertThatThrownBy(() -> source.read("0", 0L, 10)).isInstanceOf(NumberFormatException.class);
        assertThat(source.read("0", 15L, 10).entries()).extracting(Framed::value).containsExactly(3);
    }

    @Test
    void frames_are_checked() {
        assertThatThrownBy(() -> Framing.Frame.record(5, 4, 6)).isInstanceOf(IllegalArgumentException.class);
        assertThat(Framing.Frame.skip(3).isRecord()).isFalse();
        assertThat(Framing.Frame.skip(3, "why").skipped()).isEqualTo("why");
        assertThat(Framing.lengthPrefixed().readsBackwards()).isFalse();
        assertThat(Framing.lines().lastEnd(bytes("a\nb"))).isEqualTo(2);
        assertThat(Framing.jsonSeq().lastEnd(bytes("\u001Ea\n\u001Eb"))).isEqualTo(3);
        assertThat(Framing.jsonSeq().lastEnd(bytes("\u001Ea\n\u001Eb\n"))).isEqualTo(6);
        assertThatThrownBy(() -> Framed.of(4, 4, "x")).isInstanceOf(IllegalArgumentException.class);
    }
}
