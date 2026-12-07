package io.github.khopland.pgtasks.feed.web;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;

/** What each source says it reads: where, without the secrets a URL can hold. */
class DescriptionTest {

    @Test
    void a_url_is_named_without_its_user_info_query_or_fragment() {
        URI feed = URI.create("https://bot:s3cret@example.com:8443/releases.atom?token=abc#top");
        assertThat(WebFeedSource.builder(feed).build().description()).isEqualTo("Feed https://example.com:8443/releases.atom");
        assertThat(SseSource.builder(URI.create("http://localhost:9000/events?key=x")).build().description())
            .isEqualTo("Event stream http://localhost:9000/events");
        assertThat(HttpByteLog.builder(URI.create("https://logs.example.com/orders.log")).build().description())
            .isEqualTo("Log https://logs.example.com/orders.log");
    }

    @Test
    void several_places_are_named_up_to_two_and_counted_after() {
        Map<String, URI> streams = new LinkedHashMap<>();
        for (String region : new String[] {"eu", "us", "ap", "sa"}) {
            streams.put(region, URI.create("https://" + region + ".example.com/events"));
        }
        assertThat(SseSource.builder(streams).build().description())
            .as("in order, whatever the map's").isEqualTo("Event streams https://ap.example.com/events, https://eu.example.com/events and 2 more");
        assertThat(WebFeedSource.builder(Map.of("a", URI.create("https://example.com/a"))).build().description())
            .isEqualTo("Feed https://example.com/a");
        assertThat(WebFeedSource.builder(Map.of("a", URI.create("https://example.com/same?page=1"), "b", URI.create("https://example.com/same?page=2")))
            .build().description()).as("the same place twice, once").isEqualTo("Feed https://example.com/same");
    }

    @Test
    void a_log_source_says_what_its_log_reads() {
        Path file = Path.of("/var/log/orders.log");
        LogSource<String> source = LogSource.builder(ByteLog.file(file), Framing.lines(), EntryDecoder.text()).build();
        assertThat(source.description()).isEqualTo("File " + file);
        Map<String, Path> files = new LinkedHashMap<>();
        files.put("a", Path.of("/a.log"));
        files.put("b", Path.of("/b.log"));
        assertThat(ByteLog.files(files).description()).isEqualTo("Files " + Path.of("/a.log") + ", " + Path.of("/b.log"));
    }
}
