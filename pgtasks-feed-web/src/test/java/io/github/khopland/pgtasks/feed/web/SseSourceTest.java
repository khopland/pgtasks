package io.github.khopland.pgtasks.feed.web;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.source.Page;
import io.github.khopland.pgtasks.feed.test.CursorSourceTck;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An event stream that resumes after Last-Event-ID passes the TCK, and the stream format is parsed as browsers do. */
class SseSourceTest extends CursorSourceTck<ServerSentEvent, String> {

    private static TestServer server;
    private TestServer.Events events;

    @BeforeAll
    static void startServer() throws Exception {
        server = new TestServer();
    }

    @AfterAll
    static void stopServer() {
        server.close();
    }

    @Override
    protected CursorSource<ServerSentEvent, String> newSource() {
        events = server.events();
        return SseSource.builder(events.uri()).waitTime(Duration.ofMillis(300)).build();
    }

    @Override
    protected List<String> append(CursorSource<ServerSentEvent, String> source, String partition, int count) {
        return events.add(count);
    }

    @Override
    protected String id(ServerSentEvent entry) {
        return entry.data();
    }

    @Test
    void a_read_resumes_after_the_last_event_id() throws Exception {
        events.add(5);
        Page<ServerSentEvent, String> first = source().read("0", "", 3);
        assertThat(first.entries()).extracting(ServerSentEvent::id).containsExactly("1", "2", "3");
        assertThat(first.entries()).extracting(ServerSentEvent::type).containsOnly("tick");
        assertThat(first.next()).isEqualTo("3");
        assertThat(first.hasMore()).isTrue();
        Page<ServerSentEvent, String> second = source().read("0", first.next(), 10);
        assertThat(events.lastEventIds.get("last")).isEqualTo("3");
        assertThat(second.entries()).extracting(ServerSentEvent::data).containsExactly("event-4", "event-5");
        assertThat(second.next()).isEqualTo("5");
        assertThat(second.hasMore()).isFalse();
    }

    @Test
    void a_stream_that_isnt_one_fails_the_read() {
        SseSource missing = SseSource.builder(server.uri("/nowhere")).waitTime(Duration.ofMillis(100)).build();
        assertThatThrownBy(() -> missing.read("0", "", 10)).hasMessageContaining("404");
        missing.close();
    }

    @Test
    void the_format_is_parsed_as_the_html_standard_says() {
        SseSource.Parser parser = new SseSource.Parser("");
        List<ServerSentEvent> parsed = new ArrayList<>();
        for (String line : List.of("﻿: a comment", "data: first", "data:second", "", "id: 7", "", "event: update", "data",
            "id: 8\u0000", "", "id", "data:  two spaces", "retry: 10", "unknown: x", "", "data: cut")) {
            if (parser.line(line) && parser.event() != null) {
                parsed.add(parser.event());
            }
        }
        assertThat(parsed).containsExactly(
            ServerSentEvent.of("", "message", "first\nsecond"),
            ServerSentEvent.of("7", "update", ""),
            ServerSentEvent.of("", "message", " two spaces"));
        assertThat(parser.lastId()).as("the event cut short sets nothing").isEmpty();
    }

    @Test
    void settings_are_checked() {
        assertThatThrownBy(() -> SseSource.builder(server.uri("/x")).waitTime(Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SseSource.builder(server.uri("/x")).header("X", "a\nb")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SseSource.builder(java.util.Map.of())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> source().read("1", "", 1)).isInstanceOf(IllegalArgumentException.class);
    }
}
