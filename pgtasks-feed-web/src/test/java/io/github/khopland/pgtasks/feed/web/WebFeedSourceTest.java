package io.github.khopland.pgtasks.feed.web;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.pgtasks.feed.source.Page;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** What a web feed does beyond the TCK: gaps, conditional requests, updates, and what it parses. */
class WebFeedSourceTest {

    private static TestServer server;

    @BeforeAll
    static void startServer() throws Exception {
        server = new TestServer();
    }

    @AfterAll
    static void stopServer() {
        server.close();
    }

    @Test
    void a_feed_that_dropped_items_not_read_reports_a_gap_and_reads_on() throws Exception {
        TestServer.Feed feed = server.feed(TestServer.Format.ATOM, 5);
        feed.paged = false;
        List<FeedGap> gaps = new CopyOnWriteArrayList<>();
        WebFeedSource source = WebFeedSource.builder(feed.uri()).onGap(gaps::add).build();
        List<String> first = feed.add(3);
        Page<FeedItem, ItemCursor> read = source.read("0", ItemCursor.BEGINNING, 10);
        assertThat(read.entries()).extracting(FeedItem::id).containsExactlyElementsOf(first);
        assertThat(gaps).as("the beginning isn't an item read").isEmpty();

        List<String> later = feed.add(8);
        Page<FeedItem, ItemCursor> after = source.read("0", read.next(), 10);
        assertThat(after.entries()).extracting(FeedItem::id).containsExactlyElementsOf(later.subList(3, 8));
        assertThat(gaps).singleElement().satisfies(gap -> {
            assertThat(gap.cursor()).isEqualTo(read.next());
            assertThat(gap.oldest().id()).isEqualTo(later.get(3));
            assertThat(gap.pages()).isEqualTo(1);
            assertThat(gap.morePages()).isFalse();
            assertThat(gap.partition()).isEqualTo("0");
            assertThat(gap.feed()).isEqualTo(feed.uri());
        });

        assertThatThrownBy(() -> WebFeedSource.builder(feed.uri()).failOnGap().build().read("0", read.next(), 10))
            .isInstanceOf(IllegalStateException.class).hasMessageContaining("may be lost");
        source.close();
    }

    @Test
    void walking_back_stops_at_max_pages_and_says_there_are_more() throws Exception {
        TestServer.Feed feed = server.feed(TestServer.Format.JSON, 2);
        List<FeedGap> gaps = new CopyOnWriteArrayList<>();
        WebFeedSource source = WebFeedSource.builder(feed.uri()).maxPages(3).onGap(gaps::add).build();
        List<String> first = feed.add(1);
        ItemCursor cursor = source.read("0", ItemCursor.BEGINNING, 10).next();
        feed.add(10);
        assertThat(source.read("0", cursor, 100).entries()).hasSize(6);
        assertThat(gaps).singleElement().satisfies(gap -> {
            assertThat(gap.pages()).isEqualTo(3);
            assertThat(gap.morePages()).isTrue();
        });
        assertThat(first).hasSize(1);
        feed.add(1);
        gaps.clear();
        assertThat(WebFeedSource.builder(feed.uri()).maxPages(10).onGap(gaps::add).build().read("0", cursor, 100).entries()).hasSize(11);
        assertThat(gaps).isEmpty();
    }

    @Test
    void the_newest_page_is_fetched_only_if_it_changed() throws Exception {
        TestServer.Feed feed = server.feed(TestServer.Format.RSS, 10);
        WebFeedSource source = WebFeedSource.builder(feed.uri()).build();
        feed.add(3);
        Page<FeedItem, ItemCursor> read = source.read("0", ItemCursor.BEGINNING, 10);
        assertThat(source.read("0", read.next(), 10).entries()).isEmpty();
        assertThat(source.read("0", read.next(), 10).entries()).isEmpty();
        assertThat(feed.notModified).hasValue(2);
        List<String> added = feed.add(1);
        assertThat(source.read("0", read.next(), 10).entries()).extracting(FeedItem::id).isEqualTo(added);
        assertThat(feed.notModified).hasValue(2);
        assertThat(source.latest("0").id()).isEqualTo(added.getFirst());
    }

    @Test
    void an_updated_item_is_read_again_and_an_undated_one_never() throws Exception {
        TestServer.Feed feed = server.feed(TestServer.Format.ATOM, 10);
        WebFeedSource source = WebFeedSource.builder(feed.uri()).build();
        List<String> ids = feed.add(3);
        feed.add(new TestServer.Item("undated", Instant.parse("2026-01-01T00:00:00Z"), "Undated", true));
        Page<FeedItem, ItemCursor> read = source.read("0", ItemCursor.BEGINNING, 10);
        assertThat(read.entries()).extracting(FeedItem::id).containsExactlyElementsOf(ids);
        feed.replace(ids.getFirst(), new TestServer.Item(ids.getFirst(), Instant.parse("2026-06-01T00:00:00Z"), "Updated", false));
        assertThat(source.read("0", read.next(), 10).entries()).singleElement().satisfies(item -> {
            assertThat(item.id()).isEqualTo(ids.getFirst());
            assertThat(item.title()).isEqualTo("Updated");
            assertThat(item.time()).isEqualTo(Instant.parse("2026-06-01T00:00:00Z"));
        });
    }

    @Test
    void items_carry_their_fields_their_links_resolved_and_their_raw_form() throws Exception {
        TestServer.Feed atom = server.feed(TestServer.Format.ATOM, 10);
        atom.add(1);
        FeedItem entry = WebFeedSource.builder(atom.uri()).build().read("0", ItemCursor.BEGINNING, 1).entries().getFirst();
        assertThat(entry.title()).isEqualTo("Item 0");
        assertThat(entry.summary()).isEqualTo("About item-0");
        assertThat(entry.link()).isEqualTo(server.uri("/items/item-0").toString());
        assertThat(entry.raw()).startsWith("<entry xmlns=\"http://www.w3.org/2005/Atom\">").contains("<x:extra xmlns:x=\"urn:example\">item-0</x:extra>");
        assertThat(entry.cursor()).isEqualTo(ItemCursor.of(Instant.parse("2026-01-01T00:00:00Z"), "item-0"));

        TestServer.Feed json = server.feed(TestServer.Format.JSON, 10);
        json.add(1);
        FeedItem item = WebFeedSource.builder(json.uri()).build().read("0", ItemCursor.BEGINNING, 1).entries().getFirst();
        assertThat(item.raw()).contains("\"_extra\":{\"n\":1}");
        assertThat(item.link()).isEqualTo(server.uri("/items/item-0").toString());
    }

    @Test
    void several_feeds_are_partitions() throws Exception {
        TestServer.Feed eu = server.feed(TestServer.Format.ATOM, 10);
        TestServer.Feed us = server.feed(TestServer.Format.RSS, 10);
        WebFeedSource source = WebFeedSource.builder(Map.of("eu", eu.uri(), "us", us.uri())).build();
        assertThat(source.partitions()).containsExactlyInAnyOrder("eu", "us");
        List<String> fromUs = us.add(2);
        assertThat(source.read("us", ItemCursor.BEGINNING, 10).entries()).extracting(FeedItem::id).isEqualTo(fromUs);
        assertThat(source.read("eu", ItemCursor.BEGINNING, 10).entries()).isEmpty();
        assertThatThrownBy(() -> source.read("asia", ItemCursor.BEGINNING, 10)).isInstanceOf(IllegalArgumentException.class);
        assertThat(source.feed("eu")).isEqualTo(eu.uri());
    }

    @Test
    void rss_1_and_rss_dates_with_named_zones_are_read() throws Exception {
        String rdf = """
            <?xml version="1.0"?>
            <rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns="http://purl.org/rss/1.0/"
                     xmlns:dc="http://purl.org/dc/elements/1.1/">
              <channel rdf:about="http://example.com/"><title>Old</title></channel>
              <item rdf:about="http://example.com/1"><title>One</title><link>http://example.com/1</link><dc:date>2026-03-01T10:00:00+01:00</dc:date></item>
              <item rdf:about="http://example.com/2"><title>Two</title><dc:date>2026-03-02</dc:date></item>
            </rdf:RDF>
            """;
        FeedDocument document = FeedDocument.parse(rdf.getBytes(StandardCharsets.UTF_8), URI.create("http://example.com/feed"));
        assertThat(document.items()).extracting(FeedItem::id).containsExactly("http://example.com/1", "http://example.com/2");
        assertThat(document.items()).extracting(FeedItem::time)
            .containsExactly(Instant.parse("2026-03-01T09:00:00Z"), Instant.parse("2026-03-02T00:00:00Z"));

        String rss = """
            <rss version="2.0"><channel><title>t</title>
              <item><title>No guid</title><link>/a</link><pubDate>Tue, 3 Mar 2026 08:00:00 EST</pubDate></item>
              <item><title>Nothing</title><description>d</description><pubDate>03 Mar 26 13:00 GMT</pubDate></item>
            </channel></rss>
            """;
        FeedDocument plain = FeedDocument.parse(rss.getBytes(StandardCharsets.UTF_8), URI.create("http://example.com/feed"));
        assertThat(plain.items()).extracting(FeedItem::id).first().isEqualTo("http://example.com/a");
        assertThat(plain.items().get(1).id()).startsWith("sha256:");
        assertThat(plain.items()).extracting(FeedItem::time).containsOnly(Instant.parse("2026-03-03T13:00:00Z"));
        assertThat(plain.older()).isNull();
    }

    @Test
    void a_document_cant_make_the_parser_read_files(@TempDir Path dir) throws Exception {
        Path secret = Files.writeString(dir.resolve("secret.txt"), "top secret");
        String xxe = "<?xml version=\"1.0\"?><!DOCTYPE feed [<!ENTITY x SYSTEM \"" + secret.toUri() + "\">]>"
            + "<feed xmlns=\"http://www.w3.org/2005/Atom\"><entry><id>1</id><title>&x;</title><updated>2026-01-01T00:00:00Z</updated></entry></feed>";
        try {
            FeedDocument document = FeedDocument.parse(xxe.getBytes(StandardCharsets.UTF_8), URI.create("http://example.com/"));
            assertThat(document.items()).allSatisfy(item -> assertThat(item.raw() + item.title()).doesNotContain("top secret"));
        } catch (Exception refused) {
            assertThat(refused).hasMessageNotContaining("top secret");
        }
        assertThatThrownBy(() -> FeedDocument.parse("<html/>".getBytes(StandardCharsets.UTF_8), URI.create("http://example.com/")))
            .hasMessageContaining("isn't an Atom, RSS or JSON Feed document");
        assertThatThrownBy(() -> FeedDocument.parse("{\"title\":1}".getBytes(StandardCharsets.UTF_8), URI.create("http://example.com/")))
            .hasMessageContaining("no items");
    }

    @Test
    void a_document_larger_than_allowed_or_an_error_fails_the_read() {
        TestServer.Feed feed = server.feed(TestServer.Format.ATOM, 10);
        feed.add(3);
        assertThatThrownBy(() -> WebFeedSource.builder(feed.uri()).maxDocumentSize(100).build().read("0", ItemCursor.BEGINNING, 10))
            .hasMessageContaining("more than 100 bytes");
        assertThatThrownBy(() -> WebFeedSource.builder(server.uri("/missing")).build().read("0", ItemCursor.BEGINNING, 10))
            .hasMessageContaining("404");
        assertThatThrownBy(() -> WebFeedSource.builder(feed.uri()).maxPages(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WebFeedSource.builder(Map.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void cursors_are_stored_as_time_and_id() {
        ItemCursor cursor = ItemCursor.of(Instant.parse("2026-12-06T10:15:30.5Z"), "urn:uuid:1 with spaces");
        assertThat(ItemCursor.CODEC.encode(cursor)).isEqualTo("2026-12-06T10:15:30.500Z urn:uuid:1 with spaces");
        assertThat(ItemCursor.CODEC.decode(ItemCursor.CODEC.encode(cursor))).isEqualTo(cursor);
        assertThat(ItemCursor.CODEC.decode(ItemCursor.CODEC.encode(ItemCursor.BEGINNING))).isEqualTo(ItemCursor.BEGINNING);
        assertThat(ItemCursor.CODEC.decode("2026-01-01T00:00:00Z")).isEqualTo(ItemCursor.at(Instant.parse("2026-01-01T00:00:00Z")));
        assertThat(ItemCursor.at(Instant.EPOCH).afterItem()).isFalse();
        assertThatThrownBy(() -> ItemCursor.CODEC.decode("yesterday")).isInstanceOf(IllegalArgumentException.class);
        assertThat(ItemCursor.at(Instant.EPOCH)).isLessThan(ItemCursor.of(Instant.EPOCH, "a")).isGreaterThan(ItemCursor.BEGINNING);
    }

    @Test
    void dates_are_read_leniently() {
        assertThat(FeedDates.parse("2026-12-06T10:15:30Z")).isEqualTo(Instant.parse("2026-12-06T10:15:30Z"));
        assertThat(FeedDates.parse("2026-12-06t10:15:30.25+02:00")).isEqualTo(Instant.parse("2026-12-06T08:15:30.25Z"));
        assertThat(FeedDates.parse("2026-12-06 10:15:30")).isEqualTo(Instant.parse("2026-12-06T10:15:30Z"));
        assertThat(FeedDates.parse("Sun, 06 Dec 2026 10:15:30 +0100")).isEqualTo(Instant.parse("2026-12-06T09:15:30Z"));
        assertThat(FeedDates.parse("6 December 2026 10:15 PDT")).isEqualTo(Instant.parse("2026-12-06T17:15:00Z"));
        assertThat(FeedDates.parse("Sunday, 06 Dec 2026 10:15:30")).isEqualTo(Instant.parse("2026-12-06T10:15:30Z"));
        assertThat(FeedDates.parse("06 Dec 99 10:15:30 GMT")).isEqualTo(Instant.parse("1999-12-06T10:15:30Z"));
        assertThat(FeedDates.parse("soon")).isNull();
        assertThat(FeedDates.parse("31 Feb 2026 10:00 GMT")).isNull();
        assertThat(FeedDates.parse(null)).isNull();
    }
}
