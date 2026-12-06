package io.github.khopland.pgtasks.feed.web;

import java.util.List;

import io.github.khopland.pgtasks.feed.source.CursorSource;
import io.github.khopland.pgtasks.feed.test.CursorSourceTck;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;

/** A feed in one format, served in pages of ten that link to older pages, passes the TCK. */
abstract class WebFeedTck extends CursorSourceTck<FeedItem, ItemCursor> {

    private static TestServer server;
    private TestServer.Feed feed;

    @BeforeAll
    static void startServer() throws Exception {
        server = new TestServer();
    }

    @AfterAll
    static void stopServer() {
        server.close();
    }

    abstract TestServer.Format format();

    @Override
    protected CursorSource<FeedItem, ItemCursor> newSource() {
        feed = server.feed(format(), 10);
        return WebFeedSource.builder(feed.uri()).maxPages(20).build();
    }

    @Override
    protected List<String> append(CursorSource<FeedItem, ItemCursor> source, String partition, int count) {
        return feed.add(count);
    }

    @Override
    protected String id(FeedItem entry) {
        return entry.id();
    }
}
